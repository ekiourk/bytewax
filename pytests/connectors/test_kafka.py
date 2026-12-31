import re
import uuid
from concurrent.futures import wait
from datetime import timedelta
from typing import Optional, Tuple

import bytewax.operators as op
import pytest
from bytewax.connectors.kafka import (
    KafkaSink,
    KafkaSinkMessage,
    KafkaSource,
    KafkaSourceMessage,
)
from bytewax.dataflow import Dataflow
from bytewax.errors import BytewaxRuntimeError
from bytewax.testing import TestingSink, TestingSource, poll_next_batch, run_main
from confluent_kafka import (
    OFFSET_BEGINNING,
    Consumer,
    KafkaError,
    Producer,
    TopicPartition,
)
from confluent_kafka.admin import AdminClient, NewTopic
from pytest import fixture, raises

# These tests rely on the `kafka_server` fixture which spins up a
# testcontainers Kafka instance on first use. The image pull + container
# startup + readiness can take ~60-90s on a cold machine; CI pre-pulls
# the image, but bump the per-test timeout anyway so the first kafka
# test in a fresh session has comfortable headroom.
pytestmark = pytest.mark.timeout(180)


@fixture
def kafka_config(kafka_server):
    return {"bootstrap.servers": kafka_server}


@fixture
def tmp_topic(kafka_config, request):
    client = AdminClient(kafka_config)
    topic_name = f"pytest_{request.node.name}_{uuid.uuid4()}"
    wait(
        # 3 partitions.
        client.create_topics([NewTopic(topic_name, 3)], operation_timeout=5.0).values()
    )
    yield topic_name
    wait(client.delete_topics([topic_name], operation_timeout=5.0).values())


tmp_topic1 = tmp_topic
tmp_topic2 = tmp_topic


def as_k_v(m: KafkaSourceMessage) -> Tuple[bytes, bytes]:
    return m.key, m.value


def test_input(kafka_server, kafka_config, tmp_topic1, tmp_topic2):
    topics = [tmp_topic1, tmp_topic2]
    producer = Producer(kafka_config)
    inp = []
    for i, topic in enumerate(topics):
        for j in range(3):
            key = f"key-{i}-{j}".encode()
            value = f"value-{i}-{j}".encode()
            producer.produce(topic, value, key)
            inp.append((key, value))
    producer.flush()
    out = []

    flow = Dataflow("test_df")
    s = op.input(
        "inp",
        flow,
        KafkaSource([kafka_server], topics, tail=False, add_config=kafka_config),
    )
    vals = op.map("vals", s, as_k_v)
    op.output("out", vals, TestingSink(out))

    run_main(flow)

    assert sorted(out) == sorted(inp)


def test_input_resume_state(kafka_server, kafka_config, tmp_topic):
    topics = [tmp_topic]
    partition = 0
    producer = Producer(kafka_config)
    inp = []
    for i, topic in enumerate(topics):
        for j in range(3):
            key = f"key-{i}-{j}".encode()
            value = f"value-{i}-{j}".encode()
            producer.produce(topic, value, key, partition=partition)
            inp.append((key, value))
    producer.flush()

    inp = KafkaSource(
        [kafka_server], topics, batch_size=1, tail=False, add_config=kafka_config
    )
    part = inp.build_part("test", f"{partition}-{tmp_topic}", None)
    assert list(map(as_k_v, poll_next_batch(part))) == [(b"key-0-0", b"value-0-0")]
    assert list(map(as_k_v, poll_next_batch(part))) == [(b"key-0-1", b"value-0-1")]
    resume_state = part.snapshot()
    assert list(map(as_k_v, poll_next_batch(part))) == [(b"key-0-2", b"value-0-2")]
    part.close()

    inp = KafkaSource([kafka_server], topics, tail=False, add_config=kafka_config)
    part = inp.build_part("test", f"{partition}-{tmp_topic}", resume_state)
    assert part.snapshot() == resume_state
    assert list(map(as_k_v, poll_next_batch(part))) == [(b"key-0-2", b"value-0-2")]
    with raises(StopIteration):
        poll_next_batch(part)
    part.close()


def test_input_raises_on_topic_not_exist(kafka_server, kafka_config):
    out = []

    flow = Dataflow("test_df")
    s = op.input(
        "inp",
        flow,
        KafkaSource(
            [kafka_server], ["missing-topic"], tail=False, add_config=kafka_config
        ),
    )
    op.output("out", s, TestingSink(out))

    with raises(BytewaxRuntimeError) as exc_info:
        run_main(flow)

    causes = []
    ex: Optional[BaseException] = exc_info.value
    while ex is not None:
        causes.append(str(ex))
        ex = ex.__cause__
    expect = (
        "error listing partitions for Kafka topic `'missing-topic'`: "
        "Broker: Unknown topic or partition"
    )
    assert any(expect in c for c in causes), causes


def test_input_raises_on_str_brokers(kafka_server, tmp_topic):
    expect = "brokers must be an iterable and not a string"
    with raises(TypeError, match=re.escape(expect)):
        KafkaSource(kafka_server, [tmp_topic], tail=False)


def test_input_raises_on_str_topics(kafka_server, tmp_topic):
    expect = "topics must be an iterable and not a string"
    with raises(TypeError, match=re.escape(expect)):
        KafkaSource([kafka_server], tmp_topic, tail=False)


def consume_all(kafka_config, topic):
    group_config = kafka_config.copy()
    group_config["group.id"] = "BYTEWAX_UNIT_TEST"
    # Don't leave around a consumer group for this.
    group_config["enable.auto.commit"] = "false"
    group_config["enable.partition.eof"] = "true"
    consumer = Consumer(group_config)
    cluster_metadata = consumer.list_topics(topic)
    topic_metadata = cluster_metadata.topics[topic]
    # Assign does not activate consumer grouping.
    consumer.assign(
        [
            TopicPartition(topic, i, OFFSET_BEGINNING)
            for i in topic_metadata.partitions.keys()
        ]
    )
    out = []
    for msg in consumer.consume(num_messages=1000, timeout=5.0):
        if msg.error() is not None and msg.error().code() == KafkaError._PARTITION_EOF:
            continue
        assert msg.error() is None
        out.append((msg.key(), msg.value()))
    consumer.close()
    return out


def test_output(kafka_server, kafka_config, tmp_topic):
    flow = Dataflow("test_df")

    inp = [
        KafkaSinkMessage(b"key-0-0", b"value-0-0", topic=tmp_topic),
        KafkaSinkMessage(b"key-0-1", b"value-0-2", topic=tmp_topic),
        KafkaSinkMessage(b"key-0-2", b"value-0-2", topic=tmp_topic),
    ]
    s = op.input("inp", flow, TestingSource(inp))
    op.output("out", s, KafkaSink([kafka_server], tmp_topic, add_config=kafka_config))

    run_main(flow)

    out = consume_all(kafka_config, tmp_topic)
    assert sorted(out) == sorted(list(map(as_k_v, inp)))


def test_output_waits_when_local_queue_is_full(kafka_server, kafka_config, tmp_topic):
    # A local queue much smaller than the batch fills up while
    # writing; the sink must wait for room instead of failing.
    inp = [KafkaSinkMessage(f"k{i}".encode(), f"v{i}".encode()) for i in range(500)]
    flow = Dataflow("test_df")
    s = op.input("inp", flow, TestingSource(inp, batch_size=500))
    sink_config = {**kafka_config, "queue.buffering.max.messages": "10"}
    op.output("out", s, KafkaSink([kafka_server], tmp_topic, add_config=sink_config))

    run_main(flow)

    expected = list(map(as_k_v, inp))
    assert sorted(consume_all(kafka_config, tmp_topic)) == sorted(expected)


def test_output_resends_after_delivery_failure(
    kafka_server, kafka_config, tmp_topic, recovery_config
):
    # At-least-once: messages Kafka didn't accept must not count as
    # written. The dataflow fails, and resuming re-sends them.
    expected = [(f"k{i}".encode(), f"v{i}".encode()) for i in range(5)]
    producer = Producer(kafka_config)
    for key, value in expected:
        producer.produce(tmp_topic, value, key)
    producer.flush()
    # The broker doesn't auto-create topics, so nothing can be
    # delivered until this one is created below.
    out_topic = f"pytest_resend_{uuid.uuid4()}"

    flow = Dataflow("test_df")
    s = op.input(
        "inp",
        flow,
        KafkaSource([kafka_server], [tmp_topic], tail=False, add_config=kafka_config),
    )
    s = op.map("to_sink", s, lambda m: KafkaSinkMessage(m.key, m.value))
    sink_config = {**kafka_config, "message.timeout.ms": "3000"}
    op.output("out", s, KafkaSink([kafka_server], out_topic, add_config=sink_config))

    with raises(BytewaxRuntimeError) as exc_info:
        run_main(flow, epoch_interval=timedelta(0), recovery_config=recovery_config)

    causes = []
    ex: Optional[BaseException] = exc_info.value
    while ex is not None:
        causes.append(str(ex))
        ex = ex.__cause__
    expect = f"failed to deliver a message to Kafka topic {out_topic!r}"
    assert any(expect in c for c in causes), causes

    client = AdminClient(kafka_config)
    wait(client.create_topics([NewTopic(out_topic, 3)], operation_timeout=5.0).values())
    try:
        run_main(flow, epoch_interval=timedelta(0), recovery_config=recovery_config)
        # Resuming may repeat messages, but must not lose any.
        assert set(consume_all(kafka_config, out_topic)) == set(expected)
    finally:
        wait(client.delete_topics([out_topic], operation_timeout=5.0).values())
