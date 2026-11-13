"""Kafka connector tests that do not need a running broker.

The Kafka client classes the connector instantiates are replaced with
small fakes, so these run everywhere, unlike the broker-backed tests in
`test_kafka.py`.

"""

import re
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Tuple

import bytewax.connectors.kafka as kafka_mod
from bytewax.connectors.kafka import KafkaSink, KafkaSinkMessage, KafkaSource
from confluent_kafka import KafkaError as ConfluentKafkaError
from confluent_kafka import KafkaException
from pytest import fail, fixture, mark, raises

TOPIC = "topic-a"


@dataclass
class _FakePartitionMetadata:
    id: int


@dataclass
class _FakeTopicMetadata:
    partitions: Dict[int, _FakePartitionMetadata]
    error: Optional[ConfluentKafkaError] = None


@dataclass
class _FakeClusterMetadata:
    topics: Dict[str, _FakeTopicMetadata]


class _FakeAdminClient:
    """Stand-in for `confluent_kafka.admin.AdminClient`.

    Like the real client, an unknown topic is still listed, with an
    `UNKNOWN_TOPIC_OR_PART` error and no partitions, and auth callbacks
    only run from `poll` (`confluent-kafka` before 2.13).

    """

    topics: Dict[str, _FakeTopicMetadata] = {}
    list_topics_raises: Optional[KafkaException] = None
    omit_topics: bool = False
    listed: List[Tuple[str, float]] = []

    def __init__(self, config: Dict[str, Any]):
        self._oauth_cb = config.get("oauth_cb")

    def poll(self, timeout):
        if self._oauth_cb is not None:
            self._oauth_cb("")

    def list_topics(self, topic, timeout=-1):
        cls = type(self)
        cls.listed.append((topic, timeout))
        if cls.list_topics_raises is not None:
            raise cls.list_topics_raises
        if cls.omit_topics:
            return _FakeClusterMetadata({})
        unknown = _FakeTopicMetadata(
            {}, error=ConfluentKafkaError(ConfluentKafkaError.UNKNOWN_TOPIC_OR_PART)
        )
        return _FakeClusterMetadata({topic: cls.topics.get(topic, unknown)})


@fixture
def fake_admin(monkeypatch):
    monkeypatch.setattr(_FakeAdminClient, "topics", {})
    monkeypatch.setattr(_FakeAdminClient, "list_topics_raises", None)
    monkeypatch.setattr(_FakeAdminClient, "omit_topics", False)
    monkeypatch.setattr(_FakeAdminClient, "listed", [])
    monkeypatch.setattr(kafka_mod, "AdminClient", _FakeAdminClient)
    return _FakeAdminClient


@dataclass
class _FakeMsg:
    """Stand-in for the `confluent_kafka.Message` in delivery reports."""

    _topic: str

    def topic(self):
        return self._topic


@dataclass
class _FakeProducer:
    """Stand-in for `confluent_kafka.Producer`.

    Models librdkafka's local queue: `produce` raises `BufferError`
    while `queue_limit` messages are queued, or for every message if
    `too_large` (a message bigger than the whole queue). Messages stay
    counted in `len` until their delivery report is served, as in
    confluent-kafka.

    Delivery reports go to each message's `on_delivery`, or to the
    `on_delivery` in the config like librdkafka's default callback,
    with `delivery_error`. They are served one at a time, so a callback
    that raises leaves the rest for later. Queued messages are only
    delivered while waiting (`poll` with a timeout, or `flush`); this
    is stricter than librdkafka, whose `poll(0)` also serves reports
    that are already done. `purge` drops queued messages without
    waiting, like confluent-kafka's, and their `_PURGE_QUEUE` reports
    are served only by a later `flush` or `poll` with a timeout.
    `produce_error` is raised synchronously from `produce`, like
    librdkafka does for e.g. a message bigger than `message.max.bytes`.

    """

    config: Dict[str, Any]
    produced: List[Dict[str, Any]] = field(default_factory=list)
    flushes: int = 0
    flush_timeouts: List[Optional[float]] = field(default_factory=list)
    purges: int = 0
    polls: List[float] = field(default_factory=list)
    queue_limit: Optional[int] = None
    too_large: bool = False
    produce_error: Optional[ConfluentKafkaError] = None
    delivery_error: Optional[ConfluentKafkaError] = None
    _pending: List[Tuple[Any, Dict[str, Any]]] = field(default_factory=list)
    _purged: List[Tuple[Any, Dict[str, Any]]] = field(default_factory=list)
    _buffer_errors: int = 0

    def __len__(self):
        return len(self._pending)

    def produce(self, **kwargs):
        if self.produce_error is not None:
            raise KafkaException(self.produce_error)
        if self.too_large or (
            self.queue_limit is not None and len(self._pending) >= self.queue_limit
        ):
            self._buffer_errors += 1
            # Waiting can never make room for a message bigger than
            # the queue; fail the test instead of spinning forever.
            assert self._buffer_errors < 100, "retried a full queue forever"
            msg = "Local: Queue full"
            raise BufferError(msg)
        on_delivery = kwargs.pop("on_delivery", None)
        self.produced.append(kwargs)
        self._pending.append((on_delivery, kwargs))

    def _report(self, queue, err):
        while queue:
            on_delivery, kwargs = queue.pop(0)
            if on_delivery is None:
                on_delivery = self.config.get("on_delivery")
            if on_delivery is not None:
                on_delivery(err, _FakeMsg(kwargs["topic"]))

    def poll(self, timeout):
        self.polls.append(timeout)
        if timeout > 0:
            self._report(
                self._purged, ConfluentKafkaError(ConfluentKafkaError._PURGE_QUEUE)
            )
            self._report(self._pending, self.delivery_error)

    def flush(self, timeout=None):
        self.flushes += 1
        self.flush_timeouts.append(timeout)
        self._report(
            self._purged, ConfluentKafkaError(ConfluentKafkaError._PURGE_QUEUE)
        )
        self._report(self._pending, self.delivery_error)

    def purge(self):
        self.purges += 1
        self._purged.extend(self._pending)
        self._pending = []


@fixture
def fake_producer(monkeypatch):
    producers: List[_FakeProducer] = []

    def build(config):
        producer = _FakeProducer(config)
        producers.append(producer)
        return producer

    monkeypatch.setattr(kafka_mod, "Producer", build)
    return producers


def _parts(n: int) -> Dict[int, _FakePartitionMetadata]:
    return {i: _FakePartitionMetadata(i) for i in range(n)}


def test_list_parts_runs_auth_callback_before_fetching_metadata(fake_admin):
    fake_admin.topics = {"a": _FakeTopicMetadata(_parts(1))}
    listed_before_login = []

    def oauth_cb(_config):
        listed_before_login.append(list(fake_admin.listed))
        return "token", 0.0

    src = KafkaSource(["broker:9092"], ["a"], add_config={"oauth_cb": oauth_cb})

    assert src.list_parts() == ["0-a"]
    assert listed_before_login == [[]]


def test_list_parts_limits_metadata_wait_for_each_topic(fake_admin):
    fake_admin.topics = {
        "a": _FakeTopicMetadata(_parts(2)),
        "b": _FakeTopicMetadata(_parts(1)),
    }
    src = KafkaSource(["broker:9092"], ["a", "b"])

    assert src.list_parts() == ["0-a", "1-a", "0-b"]
    assert fake_admin.listed == [("a", 30.0), ("b", 30.0)]


def test_list_parts_raises_on_missing_topic(fake_admin):
    src = KafkaSource(["broker:9092"], ["missing"])

    expect = (
        "error listing partitions for Kafka topic `'missing'`: "
        "Broker: Unknown topic or partition"
    )
    with raises(RuntimeError, match=re.escape(expect)):
        src.list_parts()


def test_list_parts_raises_on_topic_error(fake_admin):
    err = ConfluentKafkaError(ConfluentKafkaError.TOPIC_AUTHORIZATION_FAILED)
    fake_admin.topics = {"a": _FakeTopicMetadata({}, error=err)}
    src = KafkaSource(["broker:9092"], ["a"])

    expect = (
        "error listing partitions for Kafka topic `'a'`: "
        "Broker: Topic authorization failed"
    )
    with raises(RuntimeError, match=re.escape(expect)):
        src.list_parts()


def test_list_parts_raises_on_unreachable_brokers(fake_admin):
    # What the real client raises once `list_topics` times out
    # without reaching any broker.
    err = KafkaException(
        ConfluentKafkaError(
            ConfluentKafkaError._TRANSPORT,
            "Failed to get metadata: Local: Broker transport failure",
        )
    )
    fake_admin.list_topics_raises = err
    src = KafkaSource(["b1:9092", "b2:9092"], ["a"])

    expect = (
        "could not fetch metadata for Kafka topic `'a'` from brokers "
        "`'b1:9092,b2:9092'` within 30 seconds: "
        "Failed to get metadata: Local: Broker transport failure"
    )
    with raises(RuntimeError, match=re.escape(expect)) as exc_info:
        src.list_parts()
    assert exc_info.value.__cause__ is err


def test_list_parts_names_brokers_from_add_config(fake_admin):
    fake_admin.list_topics_raises = KafkaException(
        ConfluentKafkaError(ConfluentKafkaError._TRANSPORT)
    )
    src = KafkaSource(
        ["ignored:9092"], ["a"], add_config={"bootstrap.servers": "real:9092"}
    )

    with raises(RuntimeError, match=re.escape("from brokers `'real:9092'`")):
        src.list_parts()


def test_list_parts_raises_if_metadata_omits_topic(fake_admin):
    # The real client reports a missing topic through the topic's
    # `error` instead; this guards against a response without it.
    fake_admin.omit_topics = True
    src = KafkaSource(["broker:9092"], ["a"])

    with raises(RuntimeError, match=re.escape("Kafka topic `'a'` was not found")):
        src.list_parts()


def test_list_parts_raises_on_no_partitions(fake_admin):
    fake_admin.topics = {"a": _FakeTopicMetadata({})}
    src = KafkaSource(["broker:9092"], ["a"])

    with raises(RuntimeError, match="no partitions listed for Kafka topic `'a'`"):
        src.list_parts()


def test_sink_build_config(fake_producer):
    sink = KafkaSink(["b1:9092", "b2:9092"], TOPIC, add_config={"acks": "all"})

    sink.build("step", 0, 1)

    (producer,) = fake_producer
    assert producer.config == {"bootstrap.servers": "b1:9092,b2:9092", "acks": "all"}


def test_sink_write_batch_topic_selection(fake_producer):
    part = KafkaSink(["b:9092"], TOPIC).build("step", 0, 1)

    part.write_batch(
        [
            KafkaSinkMessage(b"k1", b"v1"),
            KafkaSinkMessage(
                b"k2", b"v2", topic="other", headers=[("h", b"1")], timestamp=123
            ),
        ]
    )

    (producer,) = fake_producer
    assert producer.produced == [
        {"value": b"v1", "key": b"k1", "headers": [], "topic": TOPIC, "timestamp": 0},
        {
            "value": b"v2",
            "key": b"k2",
            "headers": [("h", b"1")],
            "topic": "other",
            "timestamp": 123,
        },
    ]
    # Each batch is flushed before returning.
    assert producer.flushes == 1

    part.close()
    assert producer.flushes == 2


def test_sink_write_batch_waits_when_queue_full(fake_producer):
    part = KafkaSink(["b:9092"], TOPIC).build("step", 0, 1)
    (producer,) = fake_producer
    producer.queue_limit = 1

    part.write_batch([KafkaSinkMessage(b"k1", b"v1"), KafkaSinkMessage(b"k2", b"v2")])

    assert [m["value"] for m in producer.produced] == [b"v1", b"v2"]
    # It waited for room in the queue instead of failing the batch.
    assert any(t > 0 for t in producer.polls)


def test_sink_write_batch_raises_on_delivery_failure(fake_producer):
    part = KafkaSink(["b:9092"], TOPIC).build("step", 0, 1)
    (producer,) = fake_producer
    err = ConfluentKafkaError(ConfluentKafkaError._MSG_TIMED_OUT)
    producer.delivery_error = err

    with raises(RuntimeError) as exc_info:
        part.write_batch([KafkaSinkMessage(b"k", b"v")])

    assert str(exc_info.value) == (
        f"failed to deliver a message to Kafka topic {TOPIC!r}: {err.str()}"
    )
    cause = exc_info.value.__cause__
    assert isinstance(cause, KafkaException)
    assert cause.args[0] == err


def test_sink_write_batch_raises_on_delivery_failure_while_queue_full(
    fake_producer,
):
    part = KafkaSink(["b:9092"], TOPIC).build("step", 0, 1)
    (producer,) = fake_producer
    producer.queue_limit = 1
    producer.delivery_error = ConfluentKafkaError(ConfluentKafkaError._MSG_TIMED_OUT)

    # The first message is queued, the second waits for room, and the
    # first one's failed delivery must stop the wait.
    with raises(RuntimeError, match="failed to deliver"):
        part.write_batch(
            [KafkaSinkMessage(b"k1", b"v1"), KafkaSinkMessage(b"k2", b"v2")]
        )

    assert [m["value"] for m in producer.produced] == [b"v1"]


def test_sink_write_batch_raises_on_message_larger_than_queue(fake_producer):
    part = KafkaSink(["b:9092"], TOPIC).build("step", 0, 1)
    (producer,) = fake_producer
    producer.too_large = True

    # Nothing is queued, so waiting can't make room: fail right away
    # instead of retrying forever.
    with raises(RuntimeError) as exc_info:
        part.write_batch([KafkaSinkMessage(b"k", b"v" * 10)])

    assert producer.polls == []

    assert str(exc_info.value) == (
        f"message for Kafka topic {TOPIC!r} is larger than the producer's "
        "local queue (`queue.buffering.max.kbytes`)"
    )
    assert isinstance(exc_info.value.__cause__, BufferError)


def test_sink_write_batch_wraps_produce_errors(fake_producer):
    part = KafkaSink(["b:9092"], TOPIC).build("step", 0, 1)
    (producer,) = fake_producer
    err = ConfluentKafkaError(ConfluentKafkaError.MSG_SIZE_TOO_LARGE)
    producer.produce_error = err

    with raises(RuntimeError) as exc_info:
        part.write_batch([KafkaSinkMessage(b"k", b"v")])

    assert str(exc_info.value) == (
        f"failed to produce a message to Kafka topic {TOPIC!r}: {err.str()}"
    )
    cause = exc_info.value.__cause__
    assert isinstance(cause, KafkaException)
    assert cause.args[0] == err


def test_sink_close_does_not_raise_on_delivery_failure(fake_producer):
    part = KafkaSink(["b:9092"], TOPIC).build("step", 0, 1)
    (producer,) = fake_producer
    part.write_batch([KafkaSinkMessage(b"k1", b"v1")])
    # A message is still queued when the sink is closed, and fails.
    producer.delivery_error = ConfluentKafkaError(ConfluentKafkaError._MSG_TIMED_OUT)
    producer.produce(topic=TOPIC, value=b"v2", on_delivery=part._on_delivery)

    # `close` also runs while unwinding from a failed `write_batch`;
    # raising there aborts the whole process.
    part.close()


def test_sink_close_purges_after_failed_write(fake_producer):
    part = KafkaSink(["b:9092"], TOPIC).build("step", 0, 1)
    (producer,) = fake_producer
    producer.delivery_error = ConfluentKafkaError(ConfluentKafkaError._MSG_TIMED_OUT)
    with raises(RuntimeError):
        part.write_batch([KafkaSinkMessage(b"k", b"v")])
    flushes = producer.flushes

    part.close()

    # The dataflow is failing and resuming re-sends anything queued, so
    # don't wait up to `message.timeout.ms` for it: purge, then serve
    # the purged messages' reports with a short flush timeout.
    assert producer.purges == 1
    assert producer.flushes == flushes + 1
    assert 0 < producer.flush_timeouts[-1] <= 5


@mark.parametrize(
    "exc",
    [ValueError("boom"), KeyboardInterrupt("boom"), SystemExit("boom")],
    ids=lambda exc: type(exc).__name__,
)
def test_sink_close_after_user_on_delivery_raises(fake_producer, caplog, exc):
    def on_delivery(err, msg):
        raise exc

    sink = KafkaSink(["b:9092"], TOPIC, add_config={"on_delivery": on_delivery})
    part = sink.build("step", 0, 1)
    (producer,) = fake_producer

    # The user's exception reaches the dataflow...
    with raises(type(exc), match="boom"):
        part.write_batch(
            [KafkaSinkMessage(b"k1", b"v1"), KafkaSinkMessage(b"k2", b"v2")]
        )
    flushes = producer.flushes

    # ...and `close`, which also runs while unwinding from it, must
    # neither raise, whatever the callback raises, nor wait on the
    # messages still queued.
    try:
        part.close()
    except BaseException as ex:
        fail(f"close raised {ex!r}")

    assert producer.purges == 1
    assert producer.flushes == flushes + 1
    assert 0 < producer.flush_timeouts[-1] <= 5
    # It logs the error it swallowed instead.
    assert f"error closing Kafka producer: {exc!r}" in caplog.messages


def test_sink_close_purges_after_missing_topic_mid_batch(fake_producer):
    reports = []
    sink = KafkaSink(
        ["b:9092"],
        None,
        add_config={"on_delivery": lambda err, msg: reports.append(err)},
    )
    part = sink.build("step", 0, 1)
    (producer,) = fake_producer

    with raises(RuntimeError, match="No topic to produce to"):
        part.write_batch(
            [KafkaSinkMessage(b"k1", b"v1", topic="t"), KafkaSinkMessage(b"k2", b"v2")]
        )
    flushes = producer.flushes

    part.close()

    assert producer.purges == 1
    assert producer.flushes == flushes + 1
    assert 0 < producer.flush_timeouts[-1] <= 5
    # Delivery reports for the purged message are still served.
    assert [err.code() for err in reports] == [ConfluentKafkaError._PURGE_QUEUE]


def test_sink_calls_user_on_delivery(fake_producer):
    reports = []
    sink = KafkaSink(
        ["b:9092"],
        TOPIC,
        add_config={"on_delivery": lambda err, msg: reports.append((err, msg.topic()))},
    )
    part = sink.build("step", 0, 1)

    part.write_batch(
        [KafkaSinkMessage(b"k1", b"v1"), KafkaSinkMessage(b"k2", b"v2", topic="other")]
    )

    assert reports == [(None, TOPIC), (None, "other")]


@mark.parametrize("on_delivery", ["not callable", None])
def test_sink_build_rejects_non_callable_on_delivery(fake_producer, on_delivery):
    sink = KafkaSink(["b:9092"], TOPIC, add_config={"on_delivery": on_delivery})

    with raises(TypeError, match="on_delivery"):
        sink.build("step", 0, 1)


def test_sink_write_batch_raises_without_topic(fake_producer):
    part = KafkaSink(["b:9092"], None).build("step", 0, 1)

    with raises(RuntimeError, match="No topic to produce to"):
        part.write_batch([KafkaSinkMessage(b"k", b"v")])
