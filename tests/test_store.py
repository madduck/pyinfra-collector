import sqlite3
from collections.abc import Iterator
from contextlib import AbstractContextManager, closing
from datetime import UTC, datetime, timedelta, timezone
from pathlib import Path

import pytest
from pyinfra.context import ctx_state
from pyinfra.facts import server

from pyinfra_collector import store as store_module
from pyinfra_collector.store import FactStore


@pytest.fixture
def store(tmp_path: Path) -> Iterator[FactStore]:
    with FactStore(tmp_path / "facts.sqlite3") as store:
        yield store


@pytest.mark.parametrize("fact", [server.Uptime, "server.Uptime"])
def test_record_for_accepts_collected_mapping(
    store: FactStore, fact: str | type
) -> None:
    assert store.record_for(fact, {"node1": 100, "node2": None}) == 2
    assert store.latest_for(fact) == {"node1": 100, "node2": None}
    assert store.record_for(fact, {"node1": 100, "node2": None}) == 0
    assert store.record_for(fact, {"node1": 200}) == 1
    assert store.latest_for(fact) == {"node1": 200, "node2": None}
    assert len(store.history("node1", "server.Uptime")) == 2


def test_record_for_preserves_fact_arguments(store: FactStore) -> None:
    assert store.record_for("files.File", {"node1": "a"}, "/a", flag=True) == 1
    assert store.record_for("files.File", {"node1": "b"}, path="/b") == 1
    assert store.latest_for("files.File", "/a", flag=True) == {"node1": "a"}
    assert store.latest_for("files.File", path="/b") == {"node1": "b"}
    assert store.latest_for("files.File") == {}


def test_record_for_empty_mapping_does_not_delete_observations(
    store: FactStore,
) -> None:
    store._record("node1", "server.Uptime", 100)
    assert store.record_for(server.Uptime, {}) == 0
    assert store.latest_for(server.Uptime) == {"node1": 100}


def test_record_for_persists_without_pyinfra_state(tmp_path: Path) -> None:
    path = tmp_path / "standalone.sqlite3"
    with ctx_state.use(None), FactStore(path) as store:
        assert store.record_for("server.Uptime", {"node1": 100}) == 1
    with ctx_state.use(None), FactStore(path) as store:
        assert store.latest_for("server.Uptime") == {"node1": 100}


def test_unchanged_value_stays_fresh_without_growing_history(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = tmp_path / "facts.sqlite3"
    first = datetime(2026, 1, 2, 10, tzinfo=UTC)
    observed = first + timedelta(minutes=45)
    max_age = timedelta(hours=1)
    now = first
    monkeypatch.setattr(store_module, "_now", lambda: now)

    with FactStore(path) as store:
        assert store.record_for(server.Uptime, {"node1": 100}) == 1
        now = observed
        assert store.record_for(server.Uptime, {"node1": 100}) == 0

    with FactStore(path) as store:
        now = first + timedelta(hours=1, minutes=15)
        assert store.latest_observed_for(server.Uptime, max_age) == {
            "node1": (100, observed)
        }
        now = observed + max_age
        assert store.latest_observed_for(server.Uptime, max_age) == {}
        assert store.latest_observed_for(server.Uptime, None) == {
            "node1": (100, observed)
        }
        assert store.latest_for(server.Uptime) == {"node1": 100}
        (entry,) = store.history("node1", "server.Uptime")
        assert entry.collected_at == first


def test_changed_and_out_of_order_observations(store: FactStore) -> None:
    first = datetime(2026, 1, 2, 10, tzinfo=UTC)
    delayed = first + timedelta(minutes=30)
    refreshed = first + timedelta(minutes=45)
    changed = first + timedelta(hours=1)
    fact = server.Uptime
    assert store.record_observed_for(fact, {"node1": 100}, first) == 1
    assert store.record_observed_for(fact, {"node1": 100}, refreshed) == 0

    assert store.record_observed_for(fact, {"node1": 150}, delayed) == 0
    assert store.record_observed_for(fact, {"node1": 100}, delayed) == 0
    assert store.latest_observed_for(fact, None) == {"node1": (100, refreshed)}
    assert [entry.data for entry in store.history("node1", "server.Uptime")] == [100]

    assert store.record_observed_for(fact, {"node1": 200}, changed) == 1
    assert store.record_observed_for(fact, {"node1": 100}, refreshed) == 0
    assert store.latest_observed_for(fact, None) == {"node1": (200, changed)}
    assert [entry.data for entry in store.history("node1", "server.Uptime")] == [
        200,
        100,
    ]


def test_observation_time_requires_time_zone(store: FactStore) -> None:
    with pytest.raises(ValueError, match="Observation time must include a time zone"):
        store.record_observed_for(server.Uptime, {"node1": 100}, datetime(2026, 1, 2))
    assert store.latest_for(server.Uptime) == {}


def test_freshness_distinguishes_fact_arguments_and_successful_none(
    store: FactStore, monkeypatch: pytest.MonkeyPatch
) -> None:
    first = datetime(2026, 1, 2, 10, tzinfo=UTC)
    now = first
    monkeypatch.setattr(store_module, "_now", lambda: now)
    fact = "example.Fact"
    assert store.record_for(fact, {"node1": "previous"}, "/a", max_age=1) == 1
    assert store.record_for(fact, {"node1": "other"}, "/a", max_age=2) == 1
    now += timedelta(minutes=30)
    assert store.record_for(fact, {}, "/a", max_age=2) == 0
    assert store.record_for(fact, {"node1": None}, "/a", max_age=1) == 1

    assert store.latest_for(fact, "/a", max_age=1) == {"node1": None}
    assert store.latest_observed_for(fact, None, "/a", max_age=2) == {
        "node1": ("other", first)
    }
    max_age = timedelta(minutes=30)
    assert store.latest_observed_for(fact, max_age, "/a", max_age=1) == {
        "node1": (None, now)
    }
    assert store.latest_observed_for(fact, max_age, "/a", max_age=2) == {}


@pytest.fixture
def old_store_path(tmp_path: Path) -> Path:
    path = tmp_path / "old.sqlite3"
    with closing(sqlite3.connect(path)) as conn:
        conn.executescript("""
            CREATE TABLE facts (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                collected_at TIMESTAMP NOT NULL,
                node TEXT NOT NULL,
                fact TEXT NOT NULL,
                args TEXT NOT NULL,
                data TEXT NOT NULL
            );
            CREATE INDEX facts_latest
                ON facts (node, fact, args, collected_at DESC, id DESC);
            INSERT INTO facts (collected_at, node, fact, args, data) VALUES
                ('2026-01-02T09:00:00.000000+00:00', 'node1', 'server.Uptime',
                 '{"args":[],"kwargs":{}}', '50'),
                ('2026-01-02T10:00:00.000000+00:00', 'node1', 'server.Uptime',
                 '{"args":[],"kwargs":{}}', '100');
            """)
    return path


def test_old_store_keeps_history_but_requires_a_new_observation(
    old_store_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    now = datetime(2026, 1, 2, 10, 15, tzinfo=UTC)
    monkeypatch.setattr(store_module, "_now", lambda: now)
    max_age = timedelta(hours=1)
    with FactStore(old_store_path) as store:
        assert store.latest_for(server.Uptime) == {"node1": 100}
        assert store.latest_observed_for(server.Uptime, None) == {"node1": (100, None)}
        assert store.latest_observed_for(server.Uptime, max_age) == {}
        assert store.record_for(server.Uptime, {"node1": 100}) == 0
        assert store.latest_observed_for(server.Uptime, max_age) == {
            "node1": (100, now)
        }
        assert [entry.data for entry in store.history("node1", "server.Uptime")] == [
            100,
            50,
        ]


def test_upgrade_finished_by_another_connection(
    old_store_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    original = FactStore._transaction

    def migrate_first(store: FactStore) -> AbstractContextManager[sqlite3.Connection]:
        with closing(sqlite3.connect(old_store_path)) as other:
            other.execute("ALTER TABLE facts ADD COLUMN observed_at TIMESTAMP")
        return original(store)

    monkeypatch.setattr(FactStore, "_transaction", migrate_first)
    with FactStore(old_store_path) as store:
        assert store.latest_observed_for(server.Uptime, None) == {"node1": (100, None)}


def test_reader_can_open_during_a_write(store: FactStore) -> None:
    store.record_for(server.Uptime, {"node1": 100})
    with closing(sqlite3.connect(store.path)) as writer:
        writer.execute("BEGIN IMMEDIATE")
        with FactStore(store.path) as reader:
            assert reader.latest_for(server.Uptime) == {"node1": 100}


@pytest.mark.parametrize("max_age", [timedelta(hours=1), timedelta.max])
def test_age_filter_uses_one_reference_time(
    store: FactStore, monkeypatch: pytest.MonkeyPatch, max_age: timedelta
) -> None:
    first = datetime(2026, 1, 2, 10, tzinfo=UTC)
    monkeypatch.setattr(store_module, "_now", lambda: first)
    store.record_for(server.Uptime, {"node1": 100, "node2": 200})

    clock = iter([first + timedelta(minutes=30)])
    monkeypatch.setattr(store_module, "_now", clock.__next__)
    assert store.latest_observed_for(server.Uptime, max_age) == {
        "node1": (100, first),
        "node2": (200, first),
    }


def test_record_for_failure_preserves_earlier_commits(store: FactStore) -> None:
    class BadValue:
        def __str__(self) -> str:
            raise RuntimeError("value cannot be serialised")

    with pytest.raises(RuntimeError, match="value cannot be serialised"):
        store.record_for(server.Uptime, {"node1": 100, "node2": BadValue()})
    assert store.latest_for(server.Uptime) == {"node1": 100}


def test_record_and_latest(store: FactStore) -> None:
    assert store._record("node1", "server.Uptime", 100)
    assert store.latest("node1", "server.Uptime") == 100


def test_latest_returns_none_when_unknown(store: FactStore) -> None:
    assert store.latest("node1", "server.Uptime") is None


def test_record_skips_unchanged_value(store: FactStore) -> None:
    assert store._record("node1", "server.Uptime", 100)
    assert not store._record("node1", "server.Uptime", 100)
    assert len(store.history("node1", "server.Uptime")) == 1


def test_record_keeps_changed_value(store: FactStore) -> None:
    store._record("node1", "server.Uptime", 100)
    assert store._record("node1", "server.Uptime", 200)
    assert store.latest("node1", "server.Uptime") == 200
    assert len(store.history("node1", "server.Uptime")) == 2


def test_record_distinguishes_args(store: FactStore) -> None:
    store._record("node1", "files.File", "a", {"args": ["/etc/hosts"], "kwargs": {}})
    store._record("node1", "files.File", "b", {"args": ["/etc/passwd"], "kwargs": {}})
    assert store.latest("node1", "files.File", "/etc/hosts") == "a"
    assert store.latest("node1", "files.File", "/etc/passwd") == "b"


def test_record_preserves_integer_scalars(store: FactStore) -> None:
    """A bare integer must round-trip as an integer, not as text or a corrupt value."""
    store._record("node1", "server.Uptime", 100)
    assert store.latest("node1", "server.Uptime") == 100


def test_latest_for_accepts_a_fact_class(store: FactStore) -> None:
    store._record("node1", "server.Uptime", 100)
    assert store.latest_for(server.Uptime) == {"node1": 100}


def test_reads_see_bare_record_as_no_arguments(store: FactStore) -> None:
    """A bare ``_record`` stores the same empty-argument shape a bare read asks."""
    store._record("node1", "server.Uptime", 100)
    assert store.latest("node1", "server.Uptime") == 100
    assert store.latest_for("server.Uptime") == {"node1": 100}


def test_latest_for_groups_by_node(store: FactStore) -> None:
    store._record("node1", "server.Uptime", 100)
    store._record("node2", "server.Uptime", 300)
    store._record("node1", "server.Hostname", "web1")
    assert store.latest_for("server.Uptime") == {"node1": 100, "node2": 300}


def test_latest_for_takes_newest_per_node(store: FactStore) -> None:
    store._record("node1", "server.Uptime", 100)
    store._record("node1", "server.Uptime", 200)
    assert store.latest_for("server.Uptime") == {"node1": 200}


def test_latest_for_distinguishes_args(store: FactStore) -> None:
    store._record("node1", "files.File", "a", {"args": ["/a"], "kwargs": {}})
    store._record("node1", "files.File", "b", {"args": ["/b"], "kwargs": {}})
    assert store.latest_for("files.File", "/a") == {"node1": "a"}
    assert store.latest_for("files.File", "/b") == {"node1": "b"}
    # Arguments never collected are absent, not silently mixed in.
    assert store.latest_for("files.File", "/c") == {}


def test_reads_match_keyword_arguments(store: FactStore) -> None:
    """Positional-only reads must not see facts collected with keywords."""
    store._record("node1", "files.File", "a", {"args": [], "kwargs": {"path": "/a"}})
    assert store.latest("node1", "files.File") is None
    assert store.latest("node1", "files.File", path="/a") == "a"
    assert store.history("node1", "files.File") == []
    assert [o.data for o in store.history("node1", "files.File", path="/a")] == ["a"]
    assert store.latest_for("files.File") == {}
    assert store.latest_for("files.File", path="/a") == {"node1": "a"}


def test_history_is_newest_first(store: FactStore) -> None:
    store._record("node1", "server.Uptime", 100)
    store._record("node1", "server.Uptime", 200)
    values = [
        observation.data for observation in store.history("node1", "server.Uptime")
    ]
    assert values == [200, 100]


def test_history_records_timestamp_and_args(store: FactStore) -> None:
    moment = datetime(2026, 1, 2, 3, 4, 5, 123456, tzinfo=timezone(timedelta(hours=2)))
    store.record_observed_for("files.File", {"node1": "a"}, moment, "/a")
    (observation,) = store.history("node1", "files.File", "/a")
    assert observation.collected_at == moment
    assert observation.collected_at.tzinfo is UTC
    assert store.latest_observed_for("files.File", None, "/a") == {
        "node1": ("a", moment.astimezone(UTC))
    }
    assert observation.args == {"args": ["/a"], "kwargs": {}}
    assert observation.node == "node1"
    assert observation.fact == "files.File"
    assert observation.key[0] == "node1"


def test_prune_everything(store: FactStore) -> None:
    store._record("node1", "server.Uptime", 100)
    store._record("node1", "server.Uptime", 200)
    assert store.prune() == 2
    assert store.history("node1", "server.Uptime") == []


def test_prune_keep_retains_newest_per_key(store: FactStore) -> None:
    store._record("node1", "server.Uptime", 100)
    store._record("node1", "server.Uptime", 200)
    store._record("node1", "server.Uptime", 300)
    assert store.prune(keep=1) == 2
    assert [o.data for o in store.history("node1", "server.Uptime")] == [300]


def test_prune_keep_per_key_independent(store: FactStore) -> None:
    store._record("node1", "server.Uptime", 100)
    store._record("node1", "server.Uptime", 200)
    store._record("node2", "server.Uptime", 300)
    assert store.prune(keep=1) == 1
    assert store.latest("node1", "server.Uptime") == 200
    assert store.latest("node2", "server.Uptime") == 300


def test_prune_older_than(store: FactStore) -> None:
    old = datetime.now(UTC) - timedelta(days=10)
    store._record("node1", "server.Uptime", 100, collected_at=old)
    store._record("node1", "server.Uptime", 200)
    assert store.prune(older_than=timedelta(days=1)) == 1
    assert [o.data for o in store.history("node1", "server.Uptime")] == [200]


def test_prune_older_than_combined_with_keep(store: FactStore) -> None:
    old = datetime.now(UTC) - timedelta(days=10)
    store._record("node1", "server.Uptime", 100, collected_at=old)
    store._record("node1", "server.Uptime", 200, collected_at=old)
    store._record("node1", "server.Uptime", 300)
    # Both old rows qualify, but keep=2 means only one may go.
    assert store.prune(keep=2, older_than=timedelta(days=1)) == 1
    assert [o.data for o in store.history("node1", "server.Uptime")] == [300, 200]


def test_prune_retains_freshness_only_with_its_row(
    store: FactStore, monkeypatch: pytest.MonkeyPatch
) -> None:
    first = datetime(2026, 1, 2, 10, tzinfo=UTC)
    now = first
    monkeypatch.setattr(store_module, "_now", lambda: now)
    store.record_for(server.Uptime, {"node1": 100})
    now += timedelta(minutes=15)
    store.record_for(server.Uptime, {"node1": 200})
    now += timedelta(minutes=30)
    store.record_for(server.Uptime, {"node1": 200})

    assert store.prune(keep=1) == 1
    assert store.latest_observed_for(server.Uptime, None) == {"node1": (200, now)}
    assert store.prune(older_than=timedelta(minutes=15)) == 1
    assert store.latest_observed_for(server.Uptime, None) == {}
    assert store.record_observed_for(server.Uptime, {"node1": 100}, first) == 1
    assert store.latest_observed_for(server.Uptime, None) == {"node1": (100, first)}


def test_store_is_reopenable(tmp_path: Path) -> None:
    path = tmp_path / "facts.sqlite3"
    with FactStore(path) as store:
        store._record("node1", "server.Uptime", 100)
    with FactStore(path) as store:
        assert store.latest("node1", "server.Uptime") == 100


def test_repeated_open_is_idempotent(tmp_path: Path) -> None:
    """Re-opening must not fail on the already-existing schema."""
    path = tmp_path / "facts.sqlite3"
    FactStore(path).close()
    FactStore(path).close()


def test_record_rolls_back_on_failure(
    store: FactStore, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A failure while writing must not leave a half-committed row behind."""
    calls = 0
    original = store_module._dumps

    def flaky(value: object) -> str:
        nonlocal calls
        calls += 1
        # First call is the payload; second builds the args inside the transaction.
        if calls == 2:
            raise RuntimeError("boom")
        return original(value)

    monkeypatch.setattr(store_module, "_dumps", flaky)
    with pytest.raises(RuntimeError, match="boom"):
        store._record("node1", "server.Uptime", 100)
    monkeypatch.undo()
    assert store.history("node1", "server.Uptime") == []
