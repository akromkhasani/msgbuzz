import base64
import json
import logging
import multiprocessing
import os
import signal
import threading
import time
from functools import partial
from typing import Literal, cast
from uuid import uuid4

import redis
from redis.client import Pipeline
from redis.exceptions import ResponseError

from .generic import CallbackType, ConsumerConfirm, MessageBus

_logger = logging.getLogger(__name__)


class RedisStreamNameGenerator:
    """Generates Redis key names for a topic and consumer group."""

    def __init__(self, topic_name: str, client_group: str):
        self._topic_name = topic_name
        self._client_group = client_group

    def stream_name(self) -> str:
        return self._topic_name

    def group_name(self) -> str:
        return self._client_group

    def retry_zset_name(self) -> str:
        return f"{self._topic_name}.{self._client_group}__retry"

    def retry_stream_name(self) -> str:
        return f"{self._topic_name}.{self._client_group}__retry_stream"

    def dlq_stream_name(self) -> str:
        return f"{self._topic_name}.{self._client_group}__failed"


XackdelRefPolicy = Literal["KEEPREF", "DELREF", "ACKED"]


def _ack_message(
    client: redis.Redis | Pipeline,
    stream_name: str,
    group_name: str,
    msg_id: bytes | str,
    delete_on_ack: bool = True,
    ref_policy: XackdelRefPolicy = "ACKED",
) -> None:
    if delete_on_ack:
        client.xackdel(stream_name, group_name, msg_id, ref_policy=ref_policy)
    else:
        client.xack(stream_name, group_name, msg_id)


def _build_client(conn_kwargs: dict) -> redis.Redis:
    kwargs = dict(conn_kwargs)
    url = kwargs.pop("url", None)
    kwargs["decode_responses"] = False
    if url:
        return redis.Redis.from_url(url, **kwargs)
    return redis.Redis(**kwargs)


class RedisMessageBus(MessageBus):
    """Redis Streams implementation of MessageBus."""

    def __init__(
        self,
        host: str = "127.0.0.1",
        port: int = 6379,
        db: int = 0,
        password: str | None = None,
        url: str | None = None,
        block_ms: int = 1000,
        claim_idle_ms: int = 600_000,
        maxlen: int | None = None,
        delete_on_ack: bool = True,
        xackdel_ref_policy: XackdelRefPolicy = "ACKED",
        **kwargs,
    ):
        self._conn_kwargs = {
            "host": host,
            "port": port,
            "db": db,
            "password": password,
            "url": url,
            **kwargs,
        }
        self.block_ms = block_ms
        self.claim_idle_ms = claim_idle_ms
        self.maxlen = maxlen
        self.delete_on_ack = delete_on_ack
        self.xackdel_ref_policy: XackdelRefPolicy = xackdel_ref_policy
        self._subscribers: dict[str, tuple[str, CallbackType, int]] = {}
        self._subscribers2: dict[str, tuple[str, CallbackType, int]] = {}
        self._consumers: list[RedisConsumer | RedisConsumer2] = []
        self._client: redis.Redis | None = None

    @property
    def client(self) -> redis.Redis:
        if self._client is None:
            self._client = _build_client(self._conn_kwargs)
        return self._client

    def close(self):
        if self._client is not None:
            self._client.close()
            self._client = None

    def __enter__(self) -> "RedisMessageBus":
        return self

    def __exit__(self, *args, **kwargs):
        self.close()

    def publish(
        self,
        topic_name: str,
        message: bytes,
        maxlen: int | None = None,
        **kwargs,
    ):
        effective_maxlen = maxlen if maxlen is not None else self.maxlen
        xadd_kwargs: dict = {}
        if effective_maxlen is not None:
            xadd_kwargs["maxlen"] = effective_maxlen
            xadd_kwargs["approximate"] = True
        self.client.xadd(topic_name, {b"body": message}, **xadd_kwargs)

    def on(
        self,
        topic_name: str,
        client_group: str,
        callback: CallbackType,
        workers: int = 1,
        **kwargs,
    ):
        self._subscribers[topic_name] = (
            client_group,
            callback,
            max(1, workers),
        )

    def on2(
        self,
        topic_name: str,
        client_group: str,
        callback: CallbackType,
        workers: int = 1,
        **kwargs,
    ):
        self._subscribers2[topic_name] = (
            client_group,
            callback,
            max(1, workers),
        )

    def start_consuming(self):
        if not self._subscribers and not self._subscribers2:
            return

        self._consumers = []
        for topic_name, (client_group, callback, workers) in self._subscribers.items():
            for _ in range(workers):
                self._consumers.append(
                    RedisConsumer(
                        self._conn_kwargs,
                        topic_name,
                        client_group,
                        callback,
                        block_ms=self.block_ms,
                        claim_idle_ms=self.claim_idle_ms,
                        delete_on_ack=self.delete_on_ack,
                        xackdel_ref_policy=self.xackdel_ref_policy,
                    )
                )
        for topic_name, (
            client_group,
            callback,
            workers,
        ) in self._subscribers2.items():
            for _ in range(workers):
                self._consumers.append(
                    RedisConsumer2(
                        self._conn_kwargs,
                        topic_name,
                        client_group,
                        callback,
                        block_ms=self.block_ms,
                        claim_idle_ms=self.claim_idle_ms,
                        delete_on_ack=self.delete_on_ack,
                        xackdel_ref_policy=self.xackdel_ref_policy,
                    )
                )

        if len(self._consumers) == 1:
            self._consumers[0].run()
        else:
            for c in self._consumers:
                c.start()

            prev_sigint_handler = signal.getsignal(signal.SIGINT)
            signal.signal(
                signal.SIGINT,
                partial(
                    _stop_consuming_main,
                    procs=self._consumers,
                    prev_handler=prev_sigint_handler,
                ),
            )
            if hasattr(signal, "SIGTERM"):
                prev_sigterm_handler = signal.getsignal(signal.SIGTERM)
                signal.signal(
                    signal.SIGTERM,
                    partial(
                        _stop_consuming_main,
                        procs=self._consumers,
                        prev_handler=prev_sigterm_handler,
                    ),
                )


def _stop_consuming_main(
    signum,
    frame,
    procs: "list[RedisConsumer | RedisConsumer2]",
    prev_handler=None,
    timeout: int = 5,
):
    _logger.warning("Stopping subprocesses...")
    for p in procs:
        p.terminate()
    for p in procs:
        p.join(timeout)
    for p in procs:
        if p.is_alive():
            p.kill()

    if callable(prev_handler):
        prev_handler(signum, frame)
    elif prev_handler == signal.SIG_DFL:
        _signal = signal.Signals(signum)
        signal.signal(_signal, signal.SIG_DFL)
        signal.raise_signal(_signal)


def _register_stop_signals(stop_event: threading.Event) -> None:
    prev_sigint_handler = signal.getsignal(signal.SIGINT)
    signal.signal(
        signal.SIGINT,
        partial(
            _stop_consuming,
            prev_handler=prev_sigint_handler,
            stop_event=stop_event,
        ),
    )
    if hasattr(signal, "SIGTERM"):
        prev_sigterm_handler = signal.getsignal(signal.SIGTERM)
        signal.signal(
            signal.SIGTERM,
            partial(
                _stop_consuming,
                prev_handler=prev_sigterm_handler,
                stop_event=stop_event,
            ),
        )


def _stop_consuming(
    signum, frame, prev_handler=None, stop_event: threading.Event | None = None
):
    _logger.warning("Stopping consumer...")
    if stop_event is not None:
        stop_event.set()

    if callable(prev_handler):
        prev_handler(signum, frame)
    elif prev_handler == signal.SIG_DFL:
        _signal = signal.Signals(signum)
        signal.signal(_signal, signal.SIG_DFL)
        signal.raise_signal(_signal)


class RedisConsumer(multiprocessing.Process):
    """Blocking Redis Streams consumer using XREADGROUP."""

    def __init__(
        self,
        conn_kwargs: dict,
        topic_name: str,
        client_group: str,
        callback: CallbackType,
        block_ms: int = 1000,
        claim_idle_ms: int = 600_000,
        consumer_name: str | None = None,
        delete_on_ack: bool = True,
        xackdel_ref_policy: XackdelRefPolicy = "ACKED",
    ):
        super().__init__()
        self._conn_kwargs = conn_kwargs
        self._topic_name = topic_name
        self._client_group = client_group
        self._names = RedisStreamNameGenerator(topic_name, client_group)
        self._callback = callback
        self._block_ms = block_ms
        self._claim_idle_ms = claim_idle_ms
        self._consumer_name = consumer_name
        self._delete_on_ack = delete_on_ack
        self._xackdel_ref_policy: XackdelRefPolicy = xackdel_ref_policy

    def _ensure_groups(self, client: redis.Redis) -> None:
        group = self._names.group_name()
        for stream in (self._names.stream_name(), self._names.retry_stream_name()):
            try:
                client.xgroup_create(stream, group, id="0", mkstream=True)
            except ResponseError as exc:
                if "BUSYGROUP" not in str(exc):
                    raise

    def _promote_due_retries(self, client: redis.Redis) -> None:
        now_ms = int(time.time() * 1000)
        zset = self._names.retry_zset_name()
        due_items = client.zrangebyscore(zset, "-inf", now_ms, start=0, num=10)
        for raw in due_items:
            raw = cast(bytes, raw)
            if client.zrem(zset, raw) != 1:
                continue
            data = json.loads(raw.decode("utf-8"))
            body = base64.b64decode(data["body"])
            client.xadd(
                self._names.retry_stream_name(),
                {
                    b"body": body,
                    b"retries": str(data["retries"]).encode("utf-8"),
                    b"max_retries": str(data["max_retries"]).encode("utf-8"),
                },
            )

    def _reclaim_pending(
        self, client: redis.Redis, consumer_name: str
    ) -> list[tuple[str, list[tuple[bytes, dict]]]]:
        if self._claim_idle_ms <= 0:
            return []
        group = self._names.group_name()
        reclaimed: list[tuple[str, list[tuple[bytes, dict]]]] = []
        for stream in (self._names.retry_stream_name(), self._names.stream_name()):
            _, entries, *_ = client.xautoclaim(
                stream,
                group,
                consumer_name,
                min_idle_time=self._claim_idle_ms,
                start_id="0-0",
                count=1,
            )
            if entries:
                reclaimed.append((stream, entries))
                break
        return reclaimed

    def _handle_entries(
        self,
        client: redis.Redis,
        stream_key: str | bytes,
        entries: list[tuple[bytes, dict]],
    ) -> None:
        stream_name = (
            stream_key.decode("utf-8") if isinstance(stream_key, bytes) else stream_key
        )
        group = self._names.group_name()
        for msg_id, fields in entries:
            body = fields[b"body"]
            retries = int(fields.get(b"retries", b"0"))
            max_retries = (
                int(fields[b"max_retries"]) if b"max_retries" in fields else None
            )
            if max_retries is not None and retries > max_retries:
                client.xadd(self._names.dlq_stream_name(), fields)
                _ack_message(
                    client,
                    stream_name,
                    group,
                    msg_id,
                    self._delete_on_ack,
                    self._xackdel_ref_policy,
                )
                continue

            confirm = RedisConsumerConfirm(
                client,
                self._names,
                stream_name,
                msg_id,
                fields,
                retries,
                delete_on_ack=self._delete_on_ack,
                xackdel_ref_policy=self._xackdel_ref_policy,
            )
            self._callback(confirm, body)

    def _read_once(self, client: redis.Redis, consumer_name: str) -> None:
        self._promote_due_retries(client)
        streams: dict = {
            self._names.retry_stream_name(): ">",
            self._names.stream_name(): ">",
        }
        records = client.xreadgroup(
            self._names.group_name(),
            consumer_name,
            streams,
            count=1,
            block=self._block_ms,
        )
        if not records:
            records = self._reclaim_pending(client, consumer_name)
        for stream_key, entries in records:
            # pyrefly: ignore[bad-argument-type]
            self._handle_entries(client, stream_key, entries)

    def run(self):
        stop_event = threading.Event()
        _register_stop_signals(stop_event)

        client = _build_client(self._conn_kwargs)
        consumer_name = self._consumer_name or f"{os.getpid()}-{uuid4().hex[:8]}"
        self._ensure_groups(client)

        _logger.info(
            "Waiting incoming message for topic: %s. To exit press Ctrl+C",
            self._names.stream_name(),
        )
        try:
            while not stop_event.is_set():
                self._read_once(client, consumer_name)
        finally:
            client.close()
            _logger.info("Consumer stopped")


class RedisConsumer2(RedisConsumer):
    """Polling Redis Streams consumer (non-blocking XREADGROUP + sleep)."""

    def _read_once(self, client: redis.Redis, consumer_name: str) -> None:
        self._promote_due_retries(client)
        streams: dict = {
            self._names.retry_stream_name(): ">",
            self._names.stream_name(): ">",
        }
        records = client.xreadgroup(
            self._names.group_name(),
            consumer_name,
            streams,
            count=1,
        )
        if not records:
            records = self._reclaim_pending(client, consumer_name)
        if not records:
            time.sleep(1)
            return
        for stream_key, entries in records:
            # pyrefly: ignore[bad-argument-type]
            self._handle_entries(client, stream_key, entries)


class RedisConsumerConfirm(ConsumerConfirm):
    """Ack, nack, and delayed retry operations for Redis Streams."""

    def __init__(
        self,
        client: redis.Redis,
        names: RedisStreamNameGenerator,
        stream_key: str,
        msg_id: bytes | str,
        fields: dict,
        retries: int = 0,
        delete_on_ack: bool = True,
        xackdel_ref_policy: XackdelRefPolicy = "ACKED",
    ):
        self._client = client
        self._names = names
        self._stream_key = stream_key
        self._msg_id = msg_id
        self._fields = fields
        self._retries = retries
        self._delete_on_ack = delete_on_ack
        self._xackdel_ref_policy: XackdelRefPolicy = xackdel_ref_policy

    def ack(self, pipe: Pipeline | None = None):
        _ack_message(
            pipe or self._client,
            self._stream_key,
            self._names.group_name(),
            self._msg_id,
            self._delete_on_ack,
            self._xackdel_ref_policy,
        )

    def nack(self):
        with self._client.pipeline(transaction=True) as pipe:
            pipe.xadd(self._names.dlq_stream_name(), self._fields)
            self.ack(pipe)
            pipe.execute()

    def retry(self, delay: int = 60_000, max_retries: int = 3, ack: bool = True):
        due_at_ms = int(time.time() * 1000) + delay
        msg_id_str = (
            self._msg_id.decode("utf-8")
            if isinstance(self._msg_id, bytes)
            else self._msg_id
        )
        payload = json.dumps(
            {
                "id": msg_id_str,
                "body": base64.b64encode(self._fields[b"body"]).decode("ascii"),
                "retries": self._retries + 1,
                "max_retries": max_retries,
            }
        ).encode("utf-8")
        with self._client.pipeline(transaction=True) as pipe:
            pipe.zadd(self._names.retry_zset_name(), {payload: due_at_ms})
            if ack:
                self.ack(pipe)
            pipe.execute()
