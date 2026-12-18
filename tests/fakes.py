"""A tiny in-memory stand-in for Kafka, so the tests need no running broker."""


class FakeMessage:
    def __init__(self, topic, key, value):
        self._topic = topic
        self._key = key
        self._value = value

    def topic(self):
        return self._topic

    def key(self):
        return self._key

    def value(self):
        return self._value

    def error(self):
        return None


class FakeBroker:
    def __init__(self):
        self.log = []  # (topic, key, value) in the order they were sent


class FakeProducer:
    def __init__(self, broker):
        self.broker = broker

    def produce(self, topic, key=None, value=None, callback=None):
        self.broker.log.append((topic, key, value))
        if callback:
            callback(None, None)

    def poll(self, timeout=0):
        return 0

    def flush(self):
        return 0


class FakeConsumer:
    def __init__(self, broker, topics):
        self.broker = broker
        self.topics = set(topics)
        self.position = 0

    def poll(self, timeout=None):
        while self.position < len(self.broker.log):
            topic, key, value = self.broker.log[self.position]
            self.position += 1
            if topic in self.topics:
                return FakeMessage(topic, key, value)
        return None

    def close(self):
        pass


class FakeClock:
    """Time that only moves when the code sleeps or asks for it."""

    def __init__(self, start=1000.0, step_per_call=0.0):
        self.t = start
        self.step = step_per_call

    def now(self):
        self.t += self.step
        return self.t

    def sleep(self, seconds):
        self.t += seconds
