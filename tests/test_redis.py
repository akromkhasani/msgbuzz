import base64
import json
import signal
import threading
from unittest.mock import MagicMock, patch

import pytest
from redis.exceptions import ResponseError

from msgbuzz.redis import (
    RedisConsumer,
    RedisConsumer2,
    RedisConsumerConfirm,
    RedisMessageBus,
    RedisStreamNameGenerator,
    XackdelRefPolicy,
    _build_client,
    _register_stop_signals,
    _stop_consuming,
    _stop_consuming_main,
)


class TestRedisStreamNameGenerator:
    def test_names(self):
        gen = RedisStreamNameGenerator("orders", "billing")
        assert gen.stream_name() == "orders"
        assert gen.group_name() == "billing"
        assert gen.retry_zset_name() == "orders.billing__retry"
        assert gen.retry_stream_name() == "orders.billing__retry_stream"
        assert gen.dlq_stream_name() == "orders.billing__failed"


class TestBuildClient:
    def test_build_client_host_port(self):
        with patch("msgbuzz.redis.redis.Redis") as mock_redis:
            _build_client({"host": "localhost", "port": 6379, "url": None})
            mock_redis.assert_called_once_with(
                host="localhost", port=6379, decode_responses=False
            )

    def test_build_client_url(self):
        with patch("msgbuzz.redis.redis.Redis.from_url") as mock_from_url:
            _build_client({"url": "redis://localhost:6379/1", "host": "ignored"})
            mock_from_url.assert_called_once_with(
                "redis://localhost:6379/1", host="ignored", decode_responses=False
            )


class TestRedisConsumerConfirm:
    def _make_confirm(
        self,
        msg_id=b"1-0",
        retries=0,
        delete_on_ack=False,
        xackdel_ref_policy: XackdelRefPolicy = "KEEPREF",
    ):
        client = MagicMock()
        names = RedisStreamNameGenerator("topic", "group")
        fields = {b"body": b"payload"}
        confirm = RedisConsumerConfirm(
            client,
            names,
            "topic",
            msg_id,
            fields,
            retries=retries,
            delete_on_ack=delete_on_ack,
            xackdel_ref_policy=xackdel_ref_policy,
        )
        return confirm, client, names, fields

    def test_ack(self):
        confirm, client, _, _ = self._make_confirm(msg_id=b"1-0")
        confirm.ack()
        client.xack.assert_called_once_with("topic", "group", b"1-0")
        client.xackdel.assert_not_called()

    def test_ack_with_delete_on_ack(self):
        confirm, client, _, _ = self._make_confirm(
            msg_id=b"1-0", delete_on_ack=True, xackdel_ref_policy="ACKED"
        )
        confirm.ack()
        client.xackdel.assert_called_once_with(
            "topic", "group", b"1-0", ref_policy="ACKED"
        )
        client.xack.assert_not_called()

    def test_nack(self):
        confirm, client, names, fields = self._make_confirm(msg_id=b"2-0")
        confirm.nack()
        client.pipeline.assert_called_once_with(transaction=True)
        pipe = client.pipeline.return_value.__enter__.return_value
        pipe.xadd.assert_called_once_with(names.dlq_stream_name(), fields)
        pipe.xack.assert_called_once_with("topic", "group", b"2-0")
        pipe.execute.assert_called_once_with()

    def test_nack_with_delete_on_ack(self):
        confirm, client, names, fields = self._make_confirm(
            msg_id=b"2-0", delete_on_ack=True, xackdel_ref_policy="DELREF"
        )
        confirm.nack()
        client.pipeline.assert_called_once_with(transaction=True)
        pipe = client.pipeline.return_value.__enter__.return_value
        pipe.xadd.assert_called_once_with(names.dlq_stream_name(), fields)
        pipe.xackdel.assert_called_once_with(
            "topic", "group", b"2-0", ref_policy="DELREF"
        )
        pipe.xack.assert_not_called()
        pipe.execute.assert_called_once_with()

    def test_retry_with_ack(self):
        confirm, client, names, _ = self._make_confirm(msg_id=b"3-0", retries=1)
        with patch("msgbuzz.redis.time.time", return_value=1000.0):
            confirm.retry(delay=500, max_retries=3, ack=True)

        client.pipeline.assert_called_once_with(transaction=True)
        pipe = client.pipeline.return_value.__enter__.return_value
        pipe.zadd.assert_called_once()
        zset_name, mapping = pipe.zadd.call_args[0]
        assert zset_name == names.retry_zset_name()
        assert len(mapping) == 1
        raw_payload, score = next(iter(mapping.items()))
        assert score == 1_000_500
        decoded = json.loads(raw_payload.decode("utf-8"))
        assert decoded == {
            "id": "3-0",
            "body": base64.b64encode(b"payload").decode("ascii"),
            "retries": 2,
            "max_retries": 3,
        }
        pipe.xack.assert_called_once_with("topic", "group", b"3-0")
        pipe.execute.assert_called_once_with()

    def test_retry_without_ack_str_id(self):
        confirm, client, _, _ = self._make_confirm(msg_id="4-0", retries=0)
        with patch("msgbuzz.redis.time.time", return_value=10.0):
            confirm.retry(delay=0, max_retries=2, ack=False)

        client.pipeline.assert_called_once_with(transaction=True)
        pipe = client.pipeline.return_value.__enter__.return_value
        pipe.zadd.assert_called_once()
        pipe.xack.assert_not_called()
        pipe.execute.assert_called_once_with()


class TestRedisMessageBus:
    def test_context_manager_and_close(self):
        mock_client = MagicMock()
        with patch("msgbuzz.redis._build_client", return_value=mock_client):
            with RedisMessageBus() as bus:
                assert bus.client is mock_client
                # accessing again reuses cached client
                assert bus.client is mock_client
            mock_client.close.assert_called_once()
            # calling close when already closed is a no-op
            bus.close()
            mock_client.close.assert_called_once()

    def test_publish_default_and_maxlen(self):
        mock_client = MagicMock()
        with patch("msgbuzz.redis._build_client", return_value=mock_client):
            bus = RedisMessageBus(maxlen=100)
            bus.publish("orders", b"hello")
            mock_client.xadd.assert_called_with(
                "orders", {b"body": b"hello"}, maxlen=100, approximate=True
            )

            bus.publish("orders", b"world", maxlen=50)
            mock_client.xadd.assert_called_with(
                "orders", {b"body": b"world"}, maxlen=50, approximate=True
            )

            bus_no_max = RedisMessageBus()
            bus_no_max.publish("orders", b"raw")
            mock_client.xadd.assert_called_with("orders", {b"body": b"raw"})

    def test_start_consuming_empty(self):
        bus = RedisMessageBus()
        bus.start_consuming()
        assert bus._consumers == []

    def test_start_consuming_single_consumer(self):
        bus = RedisMessageBus()
        cb = MagicMock()
        bus.on("topic", "group", cb, workers=0)
        with patch.object(RedisConsumer, "run") as mock_run:
            bus.start_consuming()
            mock_run.assert_called_once()

    def test_start_consuming_multiple_consumers_and_signals(self):
        bus = RedisMessageBus()
        cb = MagicMock()
        bus.on("t1", "g1", cb, workers=1)
        bus.on2("t2", "g2", cb, workers=1)

        with (
            patch.object(RedisConsumer, "start") as mock_start1,
            patch.object(RedisConsumer2, "start") as mock_start2,
            patch("msgbuzz.redis.signal.signal") as mock_signal,
            patch("msgbuzz.redis.signal.getsignal", return_value=signal.SIG_DFL),
        ):
            bus.start_consuming()
            mock_start1.assert_called_once()
            mock_start2.assert_called_once()
            assert mock_signal.call_count >= 1

        assert bus.delete_on_ack is True
        assert bus.xackdel_ref_policy == "ACKED"

    def test_start_consuming_forwards_delete_on_ack_options(self):
        bus = RedisMessageBus(delete_on_ack=True, xackdel_ref_policy="ACKED")
        cb = MagicMock()
        bus.on("t1", "g1", cb, workers=1)
        bus.on2("t2", "g2", cb, workers=1)

        with (
            patch.object(RedisConsumer, "start"),
            patch.object(RedisConsumer2, "start"),
            patch("msgbuzz.redis.signal.signal"),
            patch("msgbuzz.redis.signal.getsignal", return_value=signal.SIG_DFL),
        ):
            bus.start_consuming()
            assert len(bus._consumers) == 2
            for consumer in bus._consumers:
                assert consumer._delete_on_ack is True
                assert consumer._xackdel_ref_policy == "ACKED"

    def test_start_consuming_multiple_consumers_without_sigterm(self):
        bus = RedisMessageBus()
        cb = MagicMock()
        bus.on("t1", "g1", cb, workers=1)
        bus.on2("t2", "g2", cb, workers=1)

        with (
            patch.object(RedisConsumer, "start"),
            patch.object(RedisConsumer2, "start"),
            patch("msgbuzz.redis.signal.signal") as mock_signal,
            patch("msgbuzz.redis.signal.getsignal", return_value=signal.SIG_DFL),
            patch("msgbuzz.redis.hasattr", return_value=False),
        ):
            bus.start_consuming()
            mock_signal.assert_called_once()


class TestSignalHelpers:
    def test_stop_consuming_main_with_callable_prev_handler(self):
        proc_alive = MagicMock()
        proc_alive.is_alive.return_value = True
        proc_dead = MagicMock()
        proc_dead.is_alive.return_value = False
        prev = MagicMock()

        _stop_consuming_main(
            signal.SIGINT, None, procs=[proc_alive, proc_dead], prev_handler=prev
        )
        proc_alive.terminate.assert_called_once()
        proc_alive.join.assert_called_once_with(5)
        proc_alive.kill.assert_called_once()
        proc_dead.kill.assert_not_called()
        prev.assert_called_once_with(signal.SIGINT, None)

    def test_stop_consuming_main_with_sig_dfl(self):
        proc = MagicMock()
        proc.is_alive.return_value = False
        with (
            patch("msgbuzz.redis.signal.signal") as mock_sig,
            patch("msgbuzz.redis.signal.raise_signal") as mock_raise,
        ):
            _stop_consuming_main(
                signal.SIGINT, None, procs=[proc], prev_handler=signal.SIG_DFL
            )
            mock_sig.assert_called_once_with(signal.SIGINT, signal.SIG_DFL)
            mock_raise.assert_called_once_with(signal.SIGINT)

    def test_stop_consuming_main_with_sig_ign(self):
        proc = MagicMock()
        proc.is_alive.return_value = False
        with patch("msgbuzz.redis.signal.raise_signal") as mock_raise:
            _stop_consuming_main(
                signal.SIGINT, None, procs=[proc], prev_handler=signal.SIG_IGN
            )
            mock_raise.assert_not_called()

    def test_stop_consuming_sets_event_and_calls_prev(self):
        ev = threading.Event()
        prev = MagicMock()
        _stop_consuming(signal.SIGINT, None, prev_handler=prev, stop_event=ev)
        assert ev.is_set()
        prev.assert_called_once_with(signal.SIGINT, None)

    def test_stop_consuming_sig_ign(self):
        with patch("msgbuzz.redis.signal.raise_signal") as mock_raise:
            _stop_consuming(signal.SIGINT, None, prev_handler=signal.SIG_IGN)
            mock_raise.assert_not_called()

    def test_stop_consuming_sig_dfl_no_event(self):
        with (
            patch("msgbuzz.redis.signal.signal") as mock_sig,
            patch("msgbuzz.redis.signal.raise_signal") as mock_raise,
        ):
            _stop_consuming(signal.SIGINT, None, prev_handler=signal.SIG_DFL)
            mock_sig.assert_called_once_with(signal.SIGINT, signal.SIG_DFL)
            mock_raise.assert_called_once_with(signal.SIGINT)

    def test_register_stop_signals(self):
        ev = threading.Event()
        with (
            patch("msgbuzz.redis.signal.getsignal", return_value=signal.SIG_DFL),
            patch("msgbuzz.redis.signal.signal") as mock_sig,
        ):
            _register_stop_signals(ev)
            assert mock_sig.call_count >= 1

    def test_register_stop_signals_without_sigterm(self):
        ev = threading.Event()
        with (
            patch("msgbuzz.redis.signal.getsignal", return_value=signal.SIG_DFL),
            patch("msgbuzz.redis.signal.signal") as mock_sig,
            patch("msgbuzz.redis.hasattr", return_value=False),
        ):
            _register_stop_signals(ev)
            mock_sig.assert_called_once()


class TestRedisConsumer:
    def _make_consumer(
        self,
        cls=RedisConsumer,
        claim_idle_ms=60_000,
        delete_on_ack=False,
        xackdel_ref_policy: XackdelRefPolicy = "KEEPREF",
    ):
        cb = MagicMock()
        consumer = cls(
            {"host": "127.0.0.1", "port": 6379},
            "topic",
            "group",
            cb,
            block_ms=100,
            claim_idle_ms=claim_idle_ms,
            consumer_name="c1",
            delete_on_ack=delete_on_ack,
            xackdel_ref_policy=xackdel_ref_policy,
        )
        return consumer, cb

    def test_ensure_groups_ignores_busygroup_and_raises_other(self):
        consumer, _ = self._make_consumer()
        client = MagicMock()
        client.xgroup_create.side_effect = [
            ResponseError("BUSYGROUP Consumer Group name already exists"),
            None,
        ]
        consumer._ensure_groups(client)
        assert client.xgroup_create.call_count == 2

        client.xgroup_create.side_effect = ResponseError("ERR other")
        with pytest.raises(ResponseError):
            consumer._ensure_groups(client)

    def test_promote_due_retries(self):
        consumer, _ = self._make_consumer()
        client = MagicMock()
        raw1 = json.dumps(
            {
                "id": "1-0",
                "body": base64.b64encode(b"msg1").decode("ascii"),
                "retries": 1,
                "max_retries": 3,
            }
        ).encode("utf-8")
        raw2 = json.dumps(
            {
                "id": "2-0",
                "body": base64.b64encode(b"msg2").decode("ascii"),
                "retries": 2,
                "max_retries": 3,
            }
        ).encode("utf-8")
        client.zrangebyscore.return_value = [raw1, raw2]
        # raw1 claimed by this worker, raw2 claimed by another worker
        client.zrem.side_effect = [1, 0]

        consumer._promote_due_retries(client)
        client.xadd.assert_called_once_with(
            "topic.group__retry_stream",
            {b"body": b"msg1", b"retries": b"1", b"max_retries": b"3"},
        )

    def test_reclaim_pending(self):
        consumer, _ = self._make_consumer(claim_idle_ms=1000)
        client = MagicMock()
        client.xautoclaim.side_effect = [
            (b"0-0", []),
            (b"0-0", [(b"1-0", {b"body": b"reclaimed"})]),
        ]
        res = consumer._reclaim_pending(client, "c1")
        assert res == [("topic", [(b"1-0", {b"body": b"reclaimed"})])]

        consumer_disabled, _ = self._make_consumer(claim_idle_ms=0)
        assert consumer_disabled._reclaim_pending(client, "c1") == []

    def test_handle_entries_normal_and_expired(self):
        consumer, cb = self._make_consumer()
        client = MagicMock()
        entries = [
            (b"1-0", {b"body": b"ok"}),
            (
                b"2-0",
                {b"body": b"expired", b"retries": b"4", b"max_retries": b"3"},
            ),
        ]
        consumer._handle_entries(client, b"topic", entries)

        cb.assert_called_once()
        confirm, body = cb.call_args[0]
        assert isinstance(confirm, RedisConsumerConfirm)
        assert body == b"ok"
        client.xadd.assert_called_once_with(
            "topic.group__failed",
            {b"body": b"expired", b"retries": b"4", b"max_retries": b"3"},
        )
        client.xack.assert_called_once_with("topic", "group", b"2-0")

    def test_handle_entries_expired_with_delete_on_ack(self):
        consumer, cb = self._make_consumer(
            delete_on_ack=True, xackdel_ref_policy="DELREF"
        )
        client = MagicMock()
        entries = [
            (b"1-0", {b"body": b"ok"}),
            (
                b"2-0",
                {b"body": b"expired", b"retries": b"4", b"max_retries": b"3"},
            ),
        ]
        consumer._handle_entries(client, b"topic", entries)

        confirm, _ = cb.call_args[0]
        assert confirm._delete_on_ack is True
        assert confirm._xackdel_ref_policy == "DELREF"
        client.xackdel.assert_called_once_with(
            "topic", "group", b"2-0", ref_policy="DELREF"
        )
        client.xack.assert_not_called()

    def test_read_once_blocking_and_reclaim(self):
        consumer, cb = self._make_consumer()
        client = MagicMock()
        client.zrangebyscore.return_value = []
        client.xreadgroup.return_value = []
        client.xautoclaim.return_value = (b"0-0", [(b"1-0", {b"body": b"hi"})])

        consumer._read_once(client, "c1")
        cb.assert_called_once()

    def test_read_once_blocking_returns_records(self):
        consumer, cb = self._make_consumer()
        client = MagicMock()
        client.zrangebyscore.return_value = []
        client.xreadgroup.return_value = [(b"topic", [(b"1-0", {b"body": b"direct"})])]

        consumer._read_once(client, "c1")
        cb.assert_called_once()
        client.xautoclaim.assert_not_called()

    def test_run_stops_when_event_set(self):
        consumer, _ = self._make_consumer()
        client = MagicMock()
        client.zrangebyscore.return_value = []
        client.xreadgroup.return_value = []
        client.xautoclaim.return_value = (b"0-0", [])

        fake_event = MagicMock()
        fake_event.is_set.side_effect = [False, True]

        with (
            patch("msgbuzz.redis._build_client", return_value=client),
            patch("msgbuzz.redis.threading.Event", return_value=fake_event),
            patch("msgbuzz.redis._register_stop_signals"),
        ):
            consumer.run()

        client.close.assert_called_once()

    def test_consumer2_read_once_empty_sleeps_and_processes(self):
        consumer, cb = self._make_consumer(cls=RedisConsumer2)
        client = MagicMock()
        client.zrangebyscore.return_value = []
        client.xreadgroup.return_value = []
        client.xautoclaim.return_value = (b"0-0", [])

        with patch("msgbuzz.redis.time.sleep") as mock_sleep:
            consumer._read_once(client, "c1")
            mock_sleep.assert_called_once_with(1)
            cb.assert_not_called()

        client.xreadgroup.return_value = [(b"topic", [(b"1-0", {b"body": b"poll"})])]
        consumer._read_once(client, "c1")
        cb.assert_called_once()
