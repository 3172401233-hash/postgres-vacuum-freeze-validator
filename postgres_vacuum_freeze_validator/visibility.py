from __future__ import annotations

from typing import Any, Optional

from .models import (
    CommitLog,
    DatabaseInfo,
    RelationInfo,
    Snapshot,
    SnapshotVersionMissingError,
    TupleVersion,
    Xid,
    is_frozen_xid,
)


class TupleStorage:
    def __init__(self) -> None:
        self.databases: dict[str, DatabaseInfo] = {}
        self.relations: dict[str, RelationInfo] = {}
        self._versions: dict[str, list[TupleVersion]] = {}
        self._by_id: dict[str, TupleVersion] = {}

    def add_database(self, database: DatabaseInfo) -> None:
        self.databases[database.database_id] = database

    def add_relation(self, relation: RelationInfo) -> None:
        self.relations[relation.relation_id] = relation
        self._versions.setdefault(relation.relation_id, [])

    def add_version(self, version: TupleVersion) -> None:
        if version.relation_id not in self.relations:
            raise KeyError(f"unknown relation {version.relation_id}")
        self._versions.setdefault(version.relation_id, []).append(version)
        self._versions[version.relation_id].sort(key=lambda item: item.sequence)
        self._by_id[version.version_id] = version

    def get_version(self, version_id: str) -> Optional[TupleVersion]:
        return self._by_id.get(version_id)

    def versions_for(self, relation_id: str, key: str) -> list[TupleVersion]:
        return [
            version
            for version in self._versions.get(relation_id, [])
            if version.key == key
        ]

    def all_versions(self) -> list[TupleVersion]:
        return list(self._by_id.values())

    def remove_version(
        self,
        version_id: str,
        at_ms: int,
        code: str,
    ) -> TupleVersion:
        version = self._by_id[version_id]
        version.removed = True
        version.removed_at_ms = at_ms
        version.removal_code = code
        return version

    def read(
        self,
        snapshot: Snapshot,
        commit_log: CommitLog,
        relation_id: str,
        key: str,
    ) -> TupleVersion:
        chain = self.versions_for(relation_id, key)
        for version in reversed(chain):
            if tuple_version_visible(version, snapshot, commit_log):
                return version
        raise SnapshotVersionMissingError(
            f"snapshot {snapshot.snapshot_id} cannot read {relation_id}/{key}",
            {
                "snapshot_id": snapshot.snapshot_id,
                "relation_id": relation_id,
                "key": key,
                "chain_length": len(chain),
                "removed_ids": [item.version_id for item in chain if item.removed],
            },
        )

    def read_value(
        self,
        snapshot: Snapshot,
        commit_log: CommitLog,
        relation_id: str,
        key: str,
    ) -> dict[str, Any]:
        return self.read(snapshot, commit_log, relation_id, key).value


def _xid_before_snapshot(xid: Xid, snapshot: Snapshot, commit_log: CommitLog) -> bool:
    if xid in snapshot.active_xids or xid in snapshot.own_xids:
        return False
    if not commit_log.is_committed(xid):
        return False
    return xid.full < snapshot.xmax.full


def tuple_version_visible(
    version: TupleVersion,
    snapshot: Snapshot,
    commit_log: CommitLog,
) -> bool:
    if version.removed:
        return False

    insert_visible = (
        version.frozen
        or is_frozen_xid(version.xmin)
        or version.xmin in snapshot.own_xids
        or _xid_before_snapshot(version.xmin, snapshot, commit_log)
    )
    if not insert_visible:
        return False

    if version.xmax is None or is_frozen_xid(version.xmax):
        return True

    if version.xmax in snapshot.own_xids:
        return False

    delete_visible = _xid_before_snapshot(version.xmax, snapshot, commit_log)
    return not delete_visible


def visible_version_ids(
    snapshot: Snapshot,
    commit_log: CommitLog,
    storage: TupleStorage,
) -> set[str]:
    return {
        version.version_id
        for version in storage.all_versions()
        if tuple_version_visible(version, snapshot, commit_log)
    }


def min_xid(xids: list[Xid] | tuple[Xid, ...]) -> Optional[Xid]:
    if not xids:
        return None
    return min(xids, key=lambda xid: xid.full)
