from msgbuzz.generic import ConsumerConfirm, MessageBus


class TestConsumerConfirm:
    def test_abstract_methods_return_none(self):
        confirm = ConsumerConfirm()
        assert confirm.ack() is None
        assert confirm.nack() is None
        assert confirm.retry() is None


class TestMessageBus:
    def test_abstract_methods_return_none(self):
        bus = MessageBus()
        assert bus.close() is None
        assert bus.__enter__() is None
        assert bus.__exit__(None, None, None) is None
        assert bus.publish("topic", b"msg") is None
        assert bus.on("topic", "group", lambda c, m: None) is None
        assert bus.on2("topic", "group", lambda c, m: None) is None
        assert bus.start_consuming() is None
