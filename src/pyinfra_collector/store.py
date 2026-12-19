"""Persistence for collected facts.

The store keeps a history of value changes per ``(node, fact, args)`` tuple.
The latest row also tracks when a successful observation confirmed its value.

The store is a SQLite database on the controller. Callers explicitly record
mappings with :meth:`FactStore.record_for` without a pyinfra state or host
connections. The default path is resolved against the current directory.
"""

from __future__ import annotations

import json
import sqlite3
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from gettext import gettext as _
from pathlib import Path
from typing import Any

from .typedefs import FactClass, args_data, fact_id

DEFAULT_NAME = ".pyinfra-collector.sqlite3"


def default_path() -> Path:
    """Return the default store location, resolved against the current directory.

    Resolved on call, not at import, so the store follows the working directory
    of the deploy that opens it.
    """
    return Path.cwd() / DEFAULT_NAME


# `args` and `data` hold JSON text (json_extract() works on them regardless).
# They must not be declared JSON: SQLite gives an unknown type name NUMERIC
# affinity, which silently converts the text '100' to the integer 100. That
# would corrupt collected scalars and break change detection. TEXT affinity
# stores them verbatim. The table is not STRICT either, since STRICT allows only
# the six base type names and rejects TIMESTAMP.
_SCHEMA = """
CREATE TABLE IF NOT EXISTS facts (
    id           INTEGER   PRIMARY KEY AUTOINCREMENT,
    collected_at TIMESTAMP NOT NULL,
    node         TEXT      NOT NULL,
    fact         TEXT      NOT NULL,
    args         TEXT      NOT NULL,
    data         TEXT      NOT NULL,
    observed_at  TIMESTAMP
);

CREATE INDEX IF NOT EXISTS facts_latest
    ON facts (node, fact, args, collected_at DESC, id DESC);
"""


@dataclass(frozen=True)
class Observation:
    """The observation that added a value to the history of a fact.

    Attributes:
        node: Name of the node the fact was collected from.
        fact: Canonical fact id, e.g. ``server.Uptime``.
        args: Bound arguments the fact was called with, as JSON-compatible data.
        data: The collected value, as JSON-compatible data.
        collected_at: Time of the first observation on this row, in UTC.
    """

    node: str
    fact: str
    args: dict[str, Any]
    data: Any
    collected_at: datetime

    @property
    def key(self) -> tuple[str, str, str]:
        """Return the tuple identifying the fact, ignoring the value."""
        return (self.node, self.fact, _dumps(self.args))


def _dumps(value: Any) -> str:
    """Serialise a value to canonical JSON, so equal values compare equal."""
    return json.dumps(value, sort_keys=True, default=str, separators=(",", ":"))


def _args_json(args: tuple[Any, ...], kwargs: dict[str, Any]) -> str:
    """Serialise bound fact arguments to the canonical stored form."""
    return _dumps(args_data(args, kwargs))


def _now() -> datetime:
    """Return the current time with sub-second precision, in UTC."""
    return datetime.now(UTC)


def _format_time(moment: datetime) -> str:
    """Return `moment` as an ISO-8601 string, keeping microseconds."""
    return moment.astimezone(UTC).isoformat(timespec="microseconds")


class FactStore:
    """A history of collected fact values, backed by SQLite.

    The store adds a row only when the value changes for the same
    ``(node, fact, args)`` tuple. An unchanged value updates the last successful
    observation time on its row. No pyinfra state is required.
    """

    def __init__(self, path: Path | None = None) -> None:
        """Open the store, creating the database and schema if needed.

        Args:
            path: Location of the SQLite database file. Defaults to
                :func:`default_path`.
        """
        path = default_path() if path is None else path
        self.path = path
        self._conn = sqlite3.connect(path)
        self._conn.row_factory = sqlite3.Row
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.executescript(_SCHEMA)
        has_observed_at = (
            "SELECT 1 FROM pragma_table_info('facts') WHERE name = 'observed_at'"
        )
        if self._conn.execute(has_observed_at).fetchone() is None:
            with self._transaction() as conn:
                # Another opener can finish the upgrade while we wait for the lock.
                if conn.execute(has_observed_at).fetchone() is None:
                    conn.execute("ALTER TABLE facts ADD COLUMN observed_at TIMESTAMP")

    def close(self) -> None:
        """Close the underlying database connection."""
        self._conn.close()

    def __enter__(self) -> FactStore:
        """Enter a context that closes the store on exit."""
        return self

    def __exit__(self, *_: object) -> None:
        """Close the store."""
        self.close()

    @contextmanager
    def _transaction(self) -> Iterator[sqlite3.Connection]:
        """Run a block in an immediate transaction, committing on success."""
        self._conn.execute("BEGIN IMMEDIATE")
        try:
            yield self._conn
        except BaseException:
            self._conn.rollback()
            raise
        self._conn.commit()

    def latest(
        self,
        node: str,
        fact: str,
        *args: Any,
        **kwargs: Any,
    ) -> Any:
        """Return the latest value of one fact, or `None` if never collected.

        Args:
            node: Name of the node.
            fact: Canonical fact id.
            *args: Fact arguments, matching the call that collected it.
            **kwargs: Fact keyword arguments, matching the collection call.

        Returns:
            The most recently collected value, or `None`.
        """
        row = self._conn.execute(
            """
            SELECT data FROM facts
            WHERE node = ? AND fact = ? AND args = ?
            ORDER BY collected_at DESC, id DESC
            LIMIT 1
            """,
            (node, fact, _args_json(args, kwargs)),
        ).fetchone()
        return None if row is None else json.loads(row["data"])

    def record_for(
        self,
        fact: str | FactClass,
        values: Mapping[str, Any],
        *args: Any,
        **kwargs: Any,
    ) -> int:
        """Persist a mapping of node names to values for one fact.

        This method works without a pyinfra state or host connections. Only
        supplied nodes are recorded. Missing nodes remain unchanged, and
        supplied ``None`` values are recorded normally. The store uses the call
        time as the observation time for all supplied values. If you record
        results later, pass the collection time to :meth:`record_observed_for`.

        Args:
            fact: A fact class or its canonical id, such as ``server.Uptime``.
            values: Node names mapped to values.
            *args: Fact arguments, matching the collection call.
            **kwargs: Fact keyword arguments, matching the collection call.

        Returns:
            The number of new or changed values stored. Unchanged values refresh
            their timestamp without adding a row. An empty mapping returns zero.
        """
        return self.record_observed_for(fact, values, _now(), *args, **kwargs)

    def record_observed_for(
        self,
        fact: str | FactClass,
        values: Mapping[str, Any],
        observed_at: datetime,
        /,
        *args: Any,
        **kwargs: Any,
    ) -> int:
        """Record results with their collection time instead of the current time.

        Only supplied nodes are recorded. Older observations do not replace
        newer ones. Each observation commits separately. A later failure does
        not undo earlier writes.

        Args:
            fact: A fact class or its canonical id.
            values: Node names mapped to successfully collected values.
            observed_at: Time of collection for these results, with a time zone.
            *args: Fact arguments, matching the collection call.
            **kwargs: Fact keyword arguments, matching the collection call.

        Returns:
            The number of new or changed values stored, as in :meth:`record_for`.

        Raises:
            ValueError: If the observation time has no time zone.
        """
        if observed_at.utcoffset() is None:
            raise ValueError(_("Observation time must include a time zone"))
        name = fact_id(fact)
        bound = args_data(args, kwargs)
        return sum(
            self._record(node, name, data, bound, observed_at)
            for node, data in values.items()
        )

    def _record(
        self,
        node: str,
        fact: str,
        data: Any,
        args: dict[str, Any] | None = None,
        collected_at: datetime | None = None,
    ) -> bool:
        """Record one observation without adding duplicate values to history.

        Args:
            node: Name of the node the fact was collected from.
            fact: Canonical fact id.
            data: The collected value, as JSON-compatible data.
            args: Bound arguments the fact was called with.
            collected_at: Time of collection, defaults to now.

        Returns:
            `True` if a new row was inserted, `False` otherwise.
        """
        observed_at = _format_time(collected_at or _now())
        payload = _dumps(data)
        with self._transaction() as conn:
            # Built inside the transaction so a serialisation failure rolls back
            # through the same path as a write failure.
            bound = _dumps(args) if args is not None else _args_json((), {})
            previous = conn.execute(
                """
                SELECT id, data, COALESCE(observed_at, collected_at) AS latest_at
                FROM facts
                WHERE node = ? AND fact = ? AND args = ?
                ORDER BY collected_at DESC, id DESC
                LIMIT 1
                """,
                (node, fact, bound),
            ).fetchone()
            if previous is not None:
                if observed_at < previous["latest_at"]:
                    return False
                if previous["data"] == payload:
                    conn.execute(
                        "UPDATE facts SET observed_at = ? WHERE id = ?",
                        (observed_at, previous["id"]),
                    )
                    return False
            conn.execute(
                "INSERT INTO facts (collected_at, observed_at, node, fact, args, data)"
                " VALUES (?, ?, ?, ?, ?, ?)",
                (observed_at, observed_at, node, fact, bound, payload),
            )
        return True

    def latest_for(
        self,
        fact: str | FactClass,
        *args: Any,
        **kwargs: Any,
    ) -> dict[str, Any]:
        """Return the latest value of one fact for every node that reported it.

        Args:
            fact: A fact class, or its canonical fact id such as
                ``server.Uptime``.
            *args: Fact arguments, matching the call that collected it. A fact
                collected with different arguments yields one value per argument
                set, so the arguments select which set to read.
            **kwargs: Fact keyword arguments, matching the collection call.

        Returns:
            A mapping of node name to the latest value. Nodes that never reported
            the fact with these arguments are absent.
        """
        return {
            row["node"]: json.loads(row["data"])
            for row in self._latest_rows(fact, args, kwargs)
        }

    def latest_observed_for(
        self,
        fact: str | FactClass,
        max_age: timedelta | None,
        /,
        *args: Any,
        **kwargs: Any,
    ) -> dict[str, tuple[Any, datetime | None]]:
        """Return the latest value and its last successful observation per node.

        Args:
            fact: A fact class or its canonical id.
            max_age: Pass a duration to exclude values at least that old or with
                no known observation time. Age uses one UTC reference time for
                the read. Pass `None` to include all stored values. This
                argument is positional so any fact keyword can pass through.
            *args: Fact arguments, matching the collection call.
            **kwargs: Fact keyword arguments, matching the collection call.

        Returns:
            A mapping of node name to `(value, observed_at)` pairs. The time is
            in UTC, or `None` for a value not confirmed since the store upgrade.
        """
        now = _now()
        result: dict[str, tuple[Any, datetime | None]] = {}
        for row in self._latest_rows(fact, args, kwargs):
            timestamp = row["observed_at"]
            observed_at = (
                None if timestamp is None else datetime.fromisoformat(timestamp)
            )
            if max_age is None or (
                observed_at is not None and now - observed_at < max_age
            ):
                result[row["node"]] = (json.loads(row["data"]), observed_at)
        return result

    def _latest_rows(
        self, fact: str | FactClass, args: tuple[Any, ...], kwargs: dict[str, Any]
    ) -> sqlite3.Cursor:
        """Select the newest row for each node that reported this fact."""
        return self._conn.execute(
            """
            SELECT node, data, observed_at
            FROM (
                SELECT
                    node,
                    data,
                    observed_at,
                    ROW_NUMBER() OVER (
                        PARTITION BY node
                        ORDER BY collected_at DESC, id DESC
                    ) AS rn
                FROM facts
                WHERE fact = ? AND args = ?
            )
            WHERE rn = 1
            ORDER BY node
            """,
            (fact_id(fact), _args_json(args, kwargs)),
        )

    def history(
        self,
        node: str,
        fact: str,
        *args: Any,
        **kwargs: Any,
    ) -> list[Observation]:
        """Return every recorded observation of one fact, newest first.

        Args:
            node: Name of the node.
            fact: Canonical fact id.
            *args: Fact arguments, matching the call that collected it.
            **kwargs: Fact keyword arguments, matching the collection call.

        Returns:
            The observations, most recent first.
        """
        rows = self._conn.execute(
            """
            SELECT collected_at, node, fact, args, data FROM facts
            WHERE node = ? AND fact = ? AND args = ?
            ORDER BY collected_at DESC, id DESC
            """,
            (node, fact, _args_json(args, kwargs)),
        ).fetchall()
        return [
            Observation(
                node=row["node"],
                fact=row["fact"],
                args=json.loads(row["args"]),
                data=json.loads(row["data"]),
                collected_at=datetime.fromisoformat(row["collected_at"]),
            )
            for row in rows
        ]

    def prune(
        self,
        keep: int | None = None,
        older_than: timedelta | None = None,
    ) -> int:
        """Delete old observations.

        With neither argument, everything is deleted. With `keep`, the `keep`
        newest rows per ``(node, fact, args)`` tuple are retained. With
        `older_than`, only rows first collected before the cutoff can be deleted.
        If both arguments are set, a row is deleted only if both limits allow it.
        The last successful observation time stays with its row and is deleted
        along with that row. A refresh does not change the order or age used here.
        If no rows remain for a fact tuple, a later write starts its history again.

        Args:
            keep: Number of newest observations to retain per fact tuple.
            older_than: Only prune observations older than this duration.

        Returns:
            The number of rows deleted.
        """
        with self._transaction() as conn:
            if keep is None:
                if older_than is None:
                    return conn.execute("DELETE FROM facts").rowcount
                age_cutoff = _format_time(_now() - older_than)
                return conn.execute(
                    "DELETE FROM facts WHERE collected_at < ?", (age_cutoff,)
                ).rowcount

            cutoff: str | None = (
                None if older_than is None else _format_time(_now() - older_than)
            )

            delete = """
                DELETE FROM facts WHERE rowid IN (
                    SELECT rowid FROM (
                        SELECT
                            rowid,
                            collected_at,
                            ROW_NUMBER() OVER (
                                PARTITION BY node, fact, args
                                ORDER BY collected_at DESC, id DESC
                            ) AS rn
                        FROM facts
                    )
                    WHERE rn > ?
            """
            params: list[Any] = [keep]
            if cutoff is not None:
                delete += " AND collected_at < ?"
                params.append(cutoff)
            delete += ")"

            return conn.execute(delete, params).rowcount
