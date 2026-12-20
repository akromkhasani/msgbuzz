import multiprocessing as mp
import os
import signal
import time
from functools import partial
from uuid import uuid4

import pytest

from msgbuzz.pgmq import PgmqConsumer, PgmqMessageBus

pytestmark = pytest.mark.integration


def _pgmq_connection_string() -> str:
    host = "127.0.0.1"
    port = os.environ.get("PGMQ_PORT", "5432")
    user = os.environ.get("PGMQ_USER", "postgres")
    password = os.environ.get("PGMQ_PASSWORD", "postgres")
    db = os.environ.get("PGMQ_DB", "postgres")
    return f"postgresql://{user}:{password}@{host}:{port}/{db}"


def _ack_callback(out_queue, confirm, body: bytes) -> None:
    confirm.ack()
    out_queue.put(body)


def _nack_callback(out_queue, confirm, body: bytes) -> None:
    confirm.nack()
    out_queue.put(body)


def _retry_then_ack_callback(out_queue, attempts_queue, confirm, body: bytes) -> None:
    attempts_queue.put(body)
    if attempts_queue.qsize() < 2:
        confirm.retry(delay=1000, max_retries=2, ack=True)
    else:
        confirm.ack()
        out_queue.put(body)


def _always_retry_callback(out_queue, confirm, body: bytes) -> None:
    out_queue.put(body)
    confirm.retry(delay=0, max_retries=1, ack=True)


def _stop_consumer(proc: mp.Process) -> None:
    if proc.is_alive():
        proc.terminate()
        proc.join(timeout=5)
    if proc.is_alive():
        proc.kill()
        proc.join(timeout=5)


def _cleanup_queue(conn_str: str, topic: str) -> None:
    with PgmqMessageBus(connection_string=conn_str) as bus:
        try:
            bus.client.drop_queue(topic)
        except Exception:
            pass


class TestPgmqIntegration:
    def test_publish_and_consume_ack(self):
        conn_str = _pgmq_connection_string()
        topic = f"it_pgmq_{uuid4().hex[:8]}"

        with mp.Manager() as manager:
            out_q = manager.Queue()
            consumer = PgmqConsumer(
                connection_string=conn_str,
                topic_name=topic,
                callback=partial(_ack_callback, out_q),
                message_timeout=30,
                check_interval=1,
                batch_size=5,
                max_threads=1,
            )
            consumer.start()
            try:
                with PgmqMessageBus(connection_string=conn_str) as bus:
                    bus.publish(topic, b"hello pgmq", create_exchange=True)

                received = out_q.get(timeout=10)
                assert received == b"hello pgmq"

                with PgmqMessageBus(connection_string=conn_str) as bus:
                    assert bus.client.read(topic, vt=1) is None
            finally:
                _stop_consumer(consumer)
                _cleanup_queue(conn_str, topic)

    def test_nack_archives_message(self):
        conn_str = _pgmq_connection_string()
        topic = f"it_pgmq_{uuid4().hex[:8]}"

        with mp.Manager() as manager:
            out_q = manager.Queue()
            consumer = PgmqConsumer(
                connection_string=conn_str,
                topic_name=topic,
                callback=partial(_nack_callback, out_q),
                message_timeout=30,
                check_interval=1,
                batch_size=5,
                max_threads=1,
            )
            consumer.start()
            try:
                with PgmqMessageBus(connection_string=conn_str) as bus:
                    bus.publish(topic, b"bad pgmq", create_exchange=True)

                assert out_q.get(timeout=10) == b"bad pgmq"

                with PgmqMessageBus(connection_string=conn_str) as bus:
                    assert bus.client.read(topic, vt=1) is None
                    metrics = bus.client.metrics(topic)
                    assert metrics.total_messages == 1
                    assert metrics.queue_length == 0
            finally:
                _stop_consumer(consumer)
                _cleanup_queue(conn_str, topic)

    def test_retry_redelivers_then_acks(self):
        conn_str = _pgmq_connection_string()
        topic = f"it_pgmq_{uuid4().hex[:8]}"

        with mp.Manager() as manager:
            out_q = manager.Queue()
            attempts_q = manager.Queue()
            consumer = PgmqConsumer(
                connection_string=conn_str,
                topic_name=topic,
                callback=partial(_retry_then_ack_callback, out_q, attempts_q),
                message_timeout=30,
                check_interval=1,
                batch_size=5,
                max_threads=1,
            )
            consumer.start()
            try:
                with PgmqMessageBus(connection_string=conn_str) as bus:
                    bus.publish(topic, b"retry pgmq", create_exchange=True)

                assert out_q.get(timeout=10) == b"retry pgmq"
                assert attempts_q.qsize() == 2
            finally:
                _stop_consumer(consumer)
                _cleanup_queue(conn_str, topic)

    def test_retry_exceeding_max_retries_archives_message(self):
        conn_str = _pgmq_connection_string()
        topic = f"it_pgmq_{uuid4().hex[:8]}"

        with mp.Manager() as manager:
            out_q = manager.Queue()
            consumer = PgmqConsumer(
                connection_string=conn_str,
                topic_name=topic,
                callback=partial(_always_retry_callback, out_q),
                message_timeout=30,
                check_interval=1,
                batch_size=5,
                max_threads=1,
            )
            consumer.start()
            try:
                with PgmqMessageBus(connection_string=conn_str) as bus:
                    bus.publish(topic, b"expire pgmq", create_exchange=True)

                # Initial delivery + 1 retry = 2 invocations, then archived
                assert out_q.get(timeout=10) == b"expire pgmq"
                assert out_q.get(timeout=10) == b"expire pgmq"

                deadline = time.monotonic() + 5.0
                while time.monotonic() < deadline:
                    with PgmqMessageBus(connection_string=conn_str) as bus:
                        metrics = bus.client.metrics(topic)
                        if metrics.queue_length == 0:
                            break
                    time.sleep(0.1)

                with PgmqMessageBus(connection_string=conn_str) as bus:
                    assert bus.client.read(topic, vt=1) is None
                    metrics = bus.client.metrics(topic)
                    assert metrics.queue_length == 0
                    assert metrics.total_messages >= 1
            finally:
                _stop_consumer(consumer)
                _cleanup_queue(conn_str, topic)

    def test_multiworker_bus_consumes_messages(self):
        conn_str = _pgmq_connection_string()
        topic = f"it_pgmq_{uuid4().hex[:8]}"
        prev_sigint = signal.getsignal(signal.SIGINT)
        prev_sigterm = (
            signal.getsignal(signal.SIGTERM) if hasattr(signal, "SIGTERM") else None
        )

        with mp.Manager() as manager:
            out_q = manager.Queue()
            bus = PgmqMessageBus(connection_string=conn_str, message_timeout_seconds=30)
            bus.on(
                topic,
                "group",
                partial(_ack_callback, out_q),
                workers=2,
                check_interval_seconds=1,
            )
            try:
                bus.publish(topic, b"pgmq-1", create_exchange=True)
                bus.publish(topic, b"pgmq-2", create_exchange=True)
                bus.start_consuming()

                received = {out_q.get(timeout=10), out_q.get(timeout=10)}
                assert received == {b"pgmq-1", b"pgmq-2"}
            finally:
                signal.signal(signal.SIGINT, prev_sigint)
                if prev_sigterm is not None and hasattr(signal, "SIGTERM"):
                    signal.signal(signal.SIGTERM, prev_sigterm)
                # Terminate spawned child processes
                for child in mp.active_children():
                    if isinstance(child, PgmqConsumer):
                        _stop_consumer(child)
                bus.close()
                _cleanup_queue(conn_str, topic)
