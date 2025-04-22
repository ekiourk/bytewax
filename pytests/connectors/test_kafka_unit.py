"""Kafka connector tests that do not need a running broker.

The Kafka client classes the connector instantiates are replaced with
small fakes, so these run everywhere, unlike the broker-backed tests in
`test_kafka.py`.

"""

from dataclasses import dataclass
from typing import Any, Dict, List, Optional, Tuple

import bytewax.connectors.kafka as kafka_mod
from bytewax.connectors.kafka import KafkaSource
from confluent_kafka import KafkaError as ConfluentKafkaError
from confluent_kafka import KafkaException
from pytest import fixture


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
