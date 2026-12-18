import multiprocessing as mp
import os
import signal
import time
from functools import partial
from uuid import uuid4

import pika
import pytest
from pika.exceptions import ChannelClosedByBroker

from msgbuzz.rabbitmq import (
    RabbitMqConsumer,
    RabbitMqMessageBus,
    RabbitMqQueueNameGenerator,
)

pytestmark = pytest.mark.integration


def _rmq_config() -> dict:
    return {
        "host": "127.0.0.1",
        "port": int(os.environ.get("RABBITMQ_PORT", "5672")),
        "username": os.environ.get("RABBITMQ_USER", "guest"),
        "password": os.environ.get("RABBITMQ_PASS", "guest"),
    }


def _conn_params() -> pika.ConnectionParameters:
    cfg = _rmq_config()
    return pika.ConnectionParameters(
        host=cfg["host"],
        port=cfg["port"],
        credentials=pika.PlainCredentials(cfg["username"], cfg["password"]),
    )


def _wait_for_queue(queue_name: str, timeout: float = 10.0) -> None:
    deadline = time.monotonic() + timeout
    params = _conn_params()
    while time.monotonic() < deadline:
        conn = pika.BlockingConnection(params)
        try:
            ch = conn.channel()
            ch.queue_declare(queue=queue_name, passive=True)
            return
        except ChannelClosedByBroker:
            time.sleep(0.1)
        finally:
            if conn.is_open:
                conn.close()
    raise TimeoutError(f"Queue {queue_name!r} was not declared within {timeout}s")


def _ack_callback(out_queue, confirm, body: bytes) -> None:
    confirm.ack()
    out_queue.put(body)


def _nack_callback(out_queue, confirm, body: bytes) -> None:
    confirm.nack()
    out_queue.put(body)


def _retry_then_ack_callback(out_queue, attempts_queue, confirm, body: bytes) -> None:
    attempts_queue.put(body)
    count = attempts_queue.qsize()
    if count < 3:
        confirm.retry(delay=200, max_retries=3, ack=True)
    else:
        confirm.ack()
        out_queue.put(body)


def _stop_consumer(proc: mp.Process) -> None:
    if proc.is_alive():
        proc.terminate()
        proc.join(timeout=5)
    if proc.is_alive():
        proc.kill()
        proc.join(timeout=5)


def _cleanup_topic(topic: str, group: str) -> None:
    names = RabbitMqQueueNameGenerator(topic, group)
    conn = pika.BlockingConnection(_conn_params())
    try:
        ch = conn.channel()
        for q in (names.queue_name(), names.retry_queue_name(), names.dlx_queue_name()):
            ch.queue_delete(queue=q)
        for ex in (names.exchange_name(), names.retry_exchange(), names.dlx_exchange()):
            ch.exchange_delete(exchange=ex)
    finally:
        if conn.is_open:
            conn.close()


class TestRabbitMqIntegration:
    def test_publish_and_consume_ack(self):
        topic = f"it_rmq_{uuid4().hex[:8]}"
        group = "worker"
        names = RabbitMqQueueNameGenerator(topic, group)

        with mp.Manager() as manager:
            out_q = manager.Queue()
            consumer = RabbitMqConsumer(
                _conn_params(),
                topic,
                group,
                partial(_ack_callback, out_q),
            )
            consumer.start()
            try:
                _wait_for_queue(names.queue_name())
                with RabbitMqMessageBus(**_rmq_config()) as bus:
                    bus.publish(topic, b"hello rabbitmq", create_exchange=True)

                received = out_q.get(timeout=10)
                assert received == b"hello rabbitmq"

                # Verify message was acked and removed from queue
                conn = pika.BlockingConnection(_conn_params())
                try:
                    res = conn.channel().queue_declare(
                        queue=names.queue_name(), passive=True
                    )
                    assert res.method.message_count == 0
                finally:
                    conn.close()
            finally:
                _stop_consumer(consumer)
                _cleanup_topic(topic, group)

    def test_nack_routes_to_dead_letter_queue(self):
        topic = f"it_rmq_{uuid4().hex[:8]}"
        group = "worker"
        names = RabbitMqQueueNameGenerator(topic, group)

        with mp.Manager() as manager:
            out_q = manager.Queue()
            consumer = RabbitMqConsumer(
                _conn_params(),
                topic,
                group,
                partial(_nack_callback, out_q),
            )
            consumer.start()
            try:
                _wait_for_queue(names.queue_name())
                with RabbitMqMessageBus(**_rmq_config()) as bus:
                    bus.publish(topic, b"bad message", create_exchange=True)

                assert out_q.get(timeout=10) == b"bad message"

                # Message should land in the __failed DLX queue
                deadline = time.monotonic() + 5.0
                dlx_body = None
                while time.monotonic() < deadline:
                    conn = pika.BlockingConnection(_conn_params())
                    try:
                        method, _props, body = conn.channel().basic_get(
                            names.dlx_queue_name(), auto_ack=True
                        )
                        if method is not None:
                            dlx_body = body
                            break
                    finally:
                        conn.close()
                    time.sleep(0.1)

                assert dlx_body == b"bad message"
            finally:
                _stop_consumer(consumer)
                _cleanup_topic(topic, group)

    def test_retry_redelivers_then_acks(self):
        topic = f"it_rmq_{uuid4().hex[:8]}"
        group = "worker"
        names = RabbitMqQueueNameGenerator(topic, group)

        with mp.Manager() as manager:
            out_q = manager.Queue()
            attempts_q = manager.Queue()
            consumer = RabbitMqConsumer(
                _conn_params(),
                topic,
                group,
                partial(_retry_then_ack_callback, out_q, attempts_q),
            )
            consumer.start()
            try:
                _wait_for_queue(names.queue_name())
                with RabbitMqMessageBus(**_rmq_config()) as bus:
                    bus.publish(topic, b"retry me", create_exchange=True)

                assert out_q.get(timeout=10) == b"retry me"
                assert attempts_q.qsize() == 3
            finally:
                _stop_consumer(consumer)
                _cleanup_topic(topic, group)

    def test_expired_message_moves_to_dlx_without_callback(self):
        topic = f"it_rmq_{uuid4().hex[:8]}"
        group = "worker"
        names = RabbitMqQueueNameGenerator(topic, group)

        with mp.Manager() as manager:
            out_q = manager.Queue()
            consumer = RabbitMqConsumer(
                _conn_params(),
                topic,
                group,
                partial(_ack_callback, out_q),
            )
            consumer.start()
            try:
                _wait_for_queue(names.queue_name())
                with RabbitMqMessageBus(**_rmq_config()) as bus:
                    bus.publish(
                        topic,
                        b"expire me",
                        create_exchange=True,
                        headers={"x-death": [{"count": 2}], "x-max-retries": 1},
                    )

                deadline = time.monotonic() + 5.0
                dlx_body = None
                while time.monotonic() < deadline:
                    conn = pika.BlockingConnection(_conn_params())
                    try:
                        method, _props, body = conn.channel().basic_get(
                            names.dlx_queue_name(), auto_ack=True
                        )
                        if method is not None:
                            dlx_body = body
                            break
                    finally:
                        conn.close()
                    time.sleep(0.1)

                assert dlx_body == b"expire me"
                assert out_q.empty()
            finally:
                _stop_consumer(consumer)
                _cleanup_topic(topic, group)

    def test_polling_consumer2_and_multiworker_bus(self):
        topic = f"it_rmq_{uuid4().hex[:8]}"
        group = "worker2"
        names = RabbitMqQueueNameGenerator(topic, group)
        prev_sigint = signal.getsignal(signal.SIGINT)
        prev_sigterm = (
            signal.getsignal(signal.SIGTERM) if hasattr(signal, "SIGTERM") else None
        )

        with mp.Manager() as manager:
            out_q = manager.Queue()
            bus = RabbitMqMessageBus(**_rmq_config())
            bus.on2(topic, group, partial(_ack_callback, out_q), workers=2)
            bus.start_consuming()
            try:
                _wait_for_queue(names.queue_name())
                with RabbitMqMessageBus(**_rmq_config()) as pub_bus:
                    pub_bus.publish(topic, b"msg-1", create_exchange=True)
                    pub_bus.publish(topic, b"msg-2", create_exchange=True)

                received = {out_q.get(timeout=10), out_q.get(timeout=10)}
                assert received == {b"msg-1", b"msg-2"}
            finally:
                signal.signal(signal.SIGINT, prev_sigint)
                if prev_sigterm is not None and hasattr(signal, "SIGTERM"):
                    signal.signal(signal.SIGTERM, prev_sigterm)
                for c in bus._consumers:
                    _stop_consumer(c)
                _cleanup_topic(topic, group)
