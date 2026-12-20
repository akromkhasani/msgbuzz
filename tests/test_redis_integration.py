import multiprocessing as mp
import os
import time
from functools import partial
from uuid import uuid4

import pytest
import redis

from msgbuzz.redis import (
    RedisConsumer,
    RedisMessageBus,
    RedisStreamNameGenerator,
)

pytestmark = pytest.mark.integration


def _redis_config() -> dict:
    return {
        "host": "127.0.0.1",
        "port": int(os.environ.get("REDIS_PORT", "6379")),
        "username": "default",
        "password": os.environ.get("REDIS_PASSWORD", "redis"),
    }


def _redis_client() -> redis.Redis:
    cfg = _redis_config()
    return redis.Redis(
        host=cfg["host"],
        port=cfg["port"],
        username=cfg["username"],
        password=cfg["password"],
        decode_responses=False,
    )


def _wait_for_group(stream: str, group: str, timeout: float = 10.0) -> None:
    deadline = time.monotonic() + timeout
    client = _redis_client()
    try:
        while time.monotonic() < deadline:
            try:
                groups = client.xinfo_groups(stream)
                if any(
                    (
                        g["name"].decode("utf-8")
                        if isinstance(g["name"], bytes)
                        else g["name"]
                    )
                    == group
                    for g in groups
                ):
                    return
            except redis.exceptions.ResponseError:
                pass
            time.sleep(0.1)
    finally:
        client.close()
    raise TimeoutError(
        f"Group {group!r} on {stream!r} was not created within {timeout}s"
    )


def _ack_callback(out_queue, confirm, body: bytes) -> None:
    confirm.ack()
    out_queue.put(body)


def _nack_callback(out_queue, confirm, body: bytes) -> None:
    confirm.nack()
    out_queue.put(body)


def _retry_then_ack_callback(out_queue, attempts_queue, confirm, body: bytes) -> None:
    attempts_queue.put(body)
    if attempts_queue.qsize() < 3:
        confirm.retry(delay=200, max_retries=3, ack=True)
    else:
        confirm.ack()
        out_queue.put(body)


def _always_retry_callback(out_queue, confirm, body: bytes) -> None:
    out_queue.put(body)
    confirm.retry(delay=50, max_retries=1, ack=True)


def _stop_consumer(proc: mp.Process) -> None:
    if proc.is_alive():
        proc.terminate()
        proc.join(timeout=5)
    if proc.is_alive():
        proc.kill()
        proc.join(timeout=5)


def _cleanup_topic(topic: str, group: str) -> None:
    names = RedisStreamNameGenerator(topic, group)
    client = _redis_client()
    try:
        client.delete(
            names.stream_name(),
            names.retry_zset_name(),
            names.retry_stream_name(),
            names.dlq_stream_name(),
        )
    finally:
        client.close()


class TestRedisIntegration:
    def test_publish_and_consume_ack(self):
        topic = f"it_redis_{uuid4().hex[:8]}"
        group = "worker"

        with mp.Manager() as manager:
            out_q = manager.Queue()
            consumer = RedisConsumer(
                _redis_config(),
                topic,
                group,
                partial(_ack_callback, out_q),
                block_ms=200,
            )
            consumer.start()
            try:
                _wait_for_group(topic, group)
                with RedisMessageBus(**_redis_config()) as bus:
                    bus.publish(topic, b"hello redis")

                received = out_q.get(timeout=10)
                assert received == b"hello redis"
            finally:
                _stop_consumer(consumer)
                _cleanup_topic(topic, group)

    def test_nack_routes_to_dlq(self):
        topic = f"it_redis_{uuid4().hex[:8]}"
        group = "worker"
        names = RedisStreamNameGenerator(topic, group)

        with mp.Manager() as manager:
            out_q = manager.Queue()
            consumer = RedisConsumer(
                _redis_config(),
                topic,
                group,
                partial(_nack_callback, out_q),
                block_ms=200,
            )
            consumer.start()
            try:
                _wait_for_group(topic, group)
                with RedisMessageBus(**_redis_config()) as bus:
                    bus.publish(topic, b"bad redis")

                assert out_q.get(timeout=10) == b"bad redis"

                client = _redis_client()
                try:
                    dlq_entries = client.xrange(names.dlq_stream_name())
                    assert dlq_entries is not None
                    assert len(dlq_entries) == 1
                    # pyrefly: ignore[unsupported-operation]
                    assert dlq_entries[0][1][b"body"] == b"bad redis"
                finally:
                    client.close()
            finally:
                _stop_consumer(consumer)
                _cleanup_topic(topic, group)

    def test_retry_then_ack(self):
        topic = f"it_redis_{uuid4().hex[:8]}"
        group = "worker"

        with mp.Manager() as manager:
            out_q = manager.Queue()
            attempts_q = manager.Queue()
            consumer = RedisConsumer(
                _redis_config(),
                topic,
                group,
                partial(_retry_then_ack_callback, out_q, attempts_q),
                block_ms=100,
            )
            consumer.start()
            try:
                _wait_for_group(topic, group)
                with RedisMessageBus(**_redis_config()) as bus:
                    bus.publish(topic, b"retry me")

                assert out_q.get(timeout=10) == b"retry me"
                assert attempts_q.qsize() == 3
            finally:
                _stop_consumer(consumer)
                _cleanup_topic(topic, group)

    def test_max_retries_exceeded_routes_to_dlq(self):
        topic = f"it_redis_{uuid4().hex[:8]}"
        group = "worker"
        names = RedisStreamNameGenerator(topic, group)

        with mp.Manager() as manager:
            out_q = manager.Queue()
            consumer = RedisConsumer(
                _redis_config(),
                topic,
                group,
                partial(_always_retry_callback, out_q),
                block_ms=100,
            )
            consumer.start()
            try:
                _wait_for_group(topic, group)
                with RedisMessageBus(**_redis_config()) as bus:
                    bus.publish(topic, b"doomed")

                assert out_q.get(timeout=10) == b"doomed"
                assert out_q.get(timeout=10) == b"doomed"

                client = _redis_client()
                try:
                    deadline = time.monotonic() + 5.0
                    dlq_entries = []
                    while time.monotonic() < deadline:
                        dlq_entries = client.xrange(names.dlq_stream_name())
                        if dlq_entries:
                            break
                        time.sleep(0.1)
                    assert dlq_entries is not None
                    assert len(dlq_entries) == 1
                    # pyrefly: ignore[unsupported-operation]
                    assert dlq_entries[0][1][b"body"] == b"doomed"
                finally:
                    client.close()
            finally:
                _stop_consumer(consumer)
                _cleanup_topic(topic, group)

    def test_fanout_to_multiple_client_groups(self):
        topic = f"it_redis_{uuid4().hex[:8]}"

        with mp.Manager() as manager:
            out_a = manager.Queue()
            out_b = manager.Queue()
            consumer_a = RedisConsumer(
                _redis_config(),
                topic,
                "group_a",
                partial(_ack_callback, out_a),
                block_ms=200,
            )
            consumer_b = RedisConsumer(
                _redis_config(),
                topic,
                "group_b",
                partial(_ack_callback, out_b),
                block_ms=200,
            )
            consumer_a.start()
            consumer_b.start()
            try:
                _wait_for_group(topic, "group_a")
                _wait_for_group(topic, "group_b")
                with RedisMessageBus(**_redis_config()) as bus:
                    bus.publish(topic, b"fanout")

                assert out_a.get(timeout=10) == b"fanout"
                assert out_b.get(timeout=10) == b"fanout"
            finally:
                _stop_consumer(consumer_a)
                _stop_consumer(consumer_b)
                _cleanup_topic(topic, "group_a")
                _cleanup_topic(topic, "group_b")

    def test_delete_on_ack_removes_stream_entry(self):
        topic = f"it_redis_{uuid4().hex[:8]}"
        group = "worker"

        with mp.Manager() as manager:
            out_q = manager.Queue()
            consumer = RedisConsumer(
                _redis_config(),
                topic,
                group,
                partial(_ack_callback, out_q),
                block_ms=200,
                delete_on_ack=True,
                xackdel_ref_policy="DELREF",
            )
            consumer.start()
            try:
                _wait_for_group(topic, group)
                with RedisMessageBus(**_redis_config()) as bus:
                    bus.publish(topic, b"ephemeral")

                assert out_q.get(timeout=10) == b"ephemeral"

                client = _redis_client()
                try:
                    deadline = time.monotonic() + 5.0
                    entries = [1]
                    while time.monotonic() < deadline:
                        entries = client.xrange(topic)
                        if not entries:
                            break
                        time.sleep(0.1)
                    assert entries == []
                finally:
                    client.close()
            finally:
                _stop_consumer(consumer)
                _cleanup_topic(topic, group)
