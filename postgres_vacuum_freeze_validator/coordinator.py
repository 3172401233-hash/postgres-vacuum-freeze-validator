from __future__ import annotations

import dataclasses
import hashlib
import threading
from dataclasses import dataclass, field
from typing import Any, Optional

from .bounded import BoundedDeadTupleQueue, BoundedRecordStore
from .config import ValidatorConfig
from .models import (
    ConnectionInfo,
    DeadTupleCandidate,
    FeedbackRecord,
    NodeInfo,
    NodeRole,
    Snapshot,
    SnapshotStatus,
    WatermarkRecord,
    WatermarkTransition,
    Xid,
    frozen_xid,
    is_frozen_xid,
    canonical_json,
)
from .visibility import min_xid, tuple_version_visible


class SnapshotRegistry(BoundedRecordStore[Snapshot]):
    def add(self, snapshot: Snapshot) -> int:
        if snapshot.snapshot_id not in self and len(self) >= self.budget.max_entries:
            self._evict_closed_snapshot()
        return self.put(snapshot.snapshot_id, snapshot)

    def _evict_closed_snapshot(self) -> None:
        closed = [
            (snapshot.closed_at_ms or 0, key)
            for key, snapshot in self.items()
            if snapshot.status in {SnapshotStatus.CLOSED.value, SnapshotStatus.FENCED.value}
        ]
        if closed:
            closed.sort()
            self.remove(closed[0][1])


class FeedbackRegistry(BoundedRecordStore[FeedbackRecord]):
    def update(self, record: FeedbackRecord) -> int:
        if record.history:
            record.history = record.history[-16:]
        return self.put(record.replica_id, record)


class WatermarkRegistry(BoundedRecordStore[WatermarkRecord]):
    def advance(
        self,
        key: str,
        candidate: Xid,
        at_ms: int,
        reason: str,
        *,
        kind: str = "watermark",
        database_id: Optional[str] = None,
        relation_id: Optional[str] = None,
        cutoff: Optional[Xid] = None,
        history_limit: int = 16,
        allowed: Optional[Xid] = None,
    ) -> WatermarkRecord:
        existing = self.get(key)
        if existing is not None:
            if candidate < existing.frozen_xid:
                from .models import WatermarkError

                raise WatermarkError(
                    "freeze watermark cannot move backwards across XID epochs",
                    {
                        "key": key,
                        "previous": existing.frozen_xid,
                        "candidate": candidate,
                    },
                )
            if allowed is not None and candidate > allowed:
                from .models import WatermarkError

                raise WatermarkError(
                    "freeze watermark exceeds snapshot-safe horizon",
                    {"key": key, "candidate": candidate, "allowed": allowed},
                )
            history = list(existing.history)
            history.append(
                WatermarkTransition(at_ms, existing.frozen_xid, candidate, reason)
            )
            history = history[-history_limit:]
            updated = dataclasses.replace(
                existing,
                frozen_xid=candidate,
                updated_at_ms=at_ms,
                cutoff_xid=cutoff or existing.cutoff_xid,
                history=history,
            )
            self.put(key, updated)
            return updated

        record = WatermarkRecord(
            key=key,
            kind=kind,
            frozen_xid=candidate,
            updated_at_ms=at_ms,
            cutoff_xid=cutoff,
            database_id=database_id,
            relation_id=relation_id,
            history=[WatermarkTransition(at_ms, candidate, candidate, f"initialized:{reason}")],
        )
        self.put(key, record)
        return record


@dataclass(slots=True)
class AdmissionDecision:
    accepted: bool
    code: str
    action: str
    reason: str
    at_ms: int
    details: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return dataclasses.asdict(self)


class ClusterTopology:
    def __init__(self) -> None:
        self.nodes: dict[str, NodeInfo] = {}
        self.current_primary_id: Optional[str] = None
        self.term = 1
        self.timeline = 1
        self.promoted_at_ms: Optional[int] = None
        self.fencing_enabled = True
        self.events: list[dict[str, Any]] = []
        self.divergent_writes: list[dict[str, Any]] = []
        self.accepted_divergent_writes: list[dict[str, Any]] = []

    def add_node(self, node: NodeInfo) -> None:
        self.nodes[node.node_id] = node
        if node.role == NodeRole.PRIMARY.value and self.current_primary_id is None:
            self.current_primary_id = node.node_id
            self.term = node.term
            self.timeline = node.timeline

    def promote(
        self,
        candidate_id: str,
        at_ms: int,
        *,
        fence_old: bool = True,
    ) -> dict[str, Any]:
        candidate = self.nodes[candidate_id]
        if not candidate.healthy:
            raise ValueError(f"cannot promote unhealthy node {candidate_id}")
        old_primary_id = self.current_primary_id
        old_primary = self.nodes.get(old_primary_id) if old_primary_id else None

        self.term += 1
        self.timeline += 1
        if old_primary is not None:
            if fence_old:
                old_primary.role = NodeRole.FENCED_OLD_PRIMARY.value
                old_primary.writer_fenced = True
                old_primary.term = self.term - 1
            else:
                old_primary.role = NodeRole.REPLICA.value
                old_primary.writer_fenced = False

        candidate.role = NodeRole.PRIMARY.value
        candidate.term = self.term
        candidate.timeline = self.timeline
        candidate.writer_fenced = False
        candidate.promoted_at_ms = at_ms
        self.current_primary_id = candidate_id
        self.promoted_at_ms = at_ms

        event = {
            "at_ms": at_ms,
            "type": "primary_promoted",
            "new_primary": candidate_id,
            "old_primary": old_primary_id,
            "term": self.term,
            "timeline": self.timeline,
            "fence_old": fence_old,
        }
        self.events.append(event)
        return event

    def attempt_write(
        self,
        node_id: str,
        payload: str,
        at_ms: int,
        *,
        enforce_fence: Optional[bool] = None,
    ) -> AdmissionDecision:
        node = self.nodes[node_id]
        enforce = self.fencing_enabled if enforce_fence is None else enforce_fence
        stale = (
            node.node_id != self.current_primary_id
            or node.role != NodeRole.PRIMARY.value
            or node.writer_fenced
            or node.term < self.term
        )
        if node.node_id != self.current_primary_id:
            self.divergent_writes.append(
                {
                    "at_ms": at_ms,
                    "node_id": node_id,
                    "payload": payload,
                    "current_primary": self.current_primary_id,
                    "term": self.term,
                    "node_term": node.term,
                }
            )
        if enforce and stale:
            decision = AdmissionDecision(
                accepted=False,
                code="STALE_PRIMARY_FENCED",
                action="reject_write_and_require_leader_rediscovery",
                reason="write arrived at a node outside the current fenced primary epoch",
                at_ms=at_ms,
                details={
                    "node_id": node_id,
                    "current_primary": self.current_primary_id,
                    "cluster_term": self.term,
                    "node_term": node.term,
                    "writer_fenced": node.writer_fenced,
                },
            )
            self.events.append({"type": "write_rejected", **decision.to_dict()})
            return decision

        node.lsn += max(1, len(payload.encode("utf-8")))
        if node.node_id != self.current_primary_id:
            self.accepted_divergent_writes.append(
                {
                    "at_ms": at_ms,
                    "node_id": node_id,
                    "payload": payload,
                    "current_primary": self.current_primary_id,
                }
            )
        decision = AdmissionDecision(
            accepted=True,
            code="WRITE_ACCEPTED",
            action="append_to_current_primary_wal",
            reason="node is the current primary in the active term",
            at_ms=at_ms,
            details={"node_id": node_id, "lsn": node.lsn, "payload": payload},
        )
        self.events.append({"type": "write_accepted", **decision.to_dict()})
        return decision


class ConnectionPool:
    def __init__(self, pool_id: str) -> None:
        self.pool_id = pool_id
        self.connections: dict[str, ConnectionInfo] = {}

    def add_connection(self, connection: ConnectionInfo) -> None:
        self.connections[connection.connection_id] = connection

    def attach_snapshot(self, connection_id: str, snapshot_id: str, cluster: ClusterTopology) -> None:
        connection = self.connections[connection_id]
        connection.snapshot_id = snapshot_id
        connection.current_primary_id = cluster.current_primary_id or connection.current_primary_id
        connection.term = cluster.term
        connection.timeline = cluster.timeline
        connection.state = "ready"

    def discard_snapshot(self, connection_id: str, reason: str) -> None:
        connection = self.connections[connection_id]
        connection.snapshot_id = None
        connection.state = f"discarded:{reason}"


class SnapshotAdmissionController:
    def __init__(self, cluster: ClusterTopology, registry: SnapshotRegistry) -> None:
        self.cluster = cluster
        self.registry = registry

    def admit(
        self,
        snapshot_id: str,
        presented_term: int,
        presented_primary_id: str,
        at_ms: int,
    ) -> AdmissionDecision:
        snapshot = self.registry.get(snapshot_id)
        if snapshot is None:
            return AdmissionDecision(
                False,
                "UNKNOWN_SNAPSHOT_TOKEN",
                "discard_connection_and_create_fresh_snapshot",
                "snapshot token is not registered in the bounded snapshot ledger",
                at_ms,
                {"snapshot_id": snapshot_id},
            )
        if (
            presented_term != self.cluster.term
            or presented_primary_id != self.cluster.current_primary_id
        ):
            return AdmissionDecision(
                False,
                "STALE_FENCE_TOKEN",
                "reject_token_clear_pool_cache_and_reconnect",
                "snapshot belongs to an older primary term or topology epoch",
                at_ms,
                {
                    "snapshot_id": snapshot_id,
                    "presented_term": presented_term,
                    "presented_primary": presented_primary_id,
                    "cluster_term": self.cluster.term,
                    "current_primary": self.cluster.current_primary_id,
                    "snapshot_term": snapshot.term,
                    "snapshot_node": snapshot.node_id,
                },
            )
        if snapshot.term != self.cluster.term or snapshot.node_id != self.cluster.current_primary_id:
            return AdmissionDecision(
                False,
                "SNAPSHOT_BOUND_TO_OLD_EPOCH",
                "reject_and_refresh_snapshot",
                "registered snapshot is not bound to the current primary",
                at_ms,
                {"snapshot_id": snapshot_id},
            )
        if snapshot.status not in {
            SnapshotStatus.ACTIVE.value,
            SnapshotStatus.RENEWED.value,
        }:
            return AdmissionDecision(
                False,
                "SNAPSHOT_NOT_ACTIVE",
                "reject_and_refresh_snapshot",
                f"snapshot status is {snapshot.status}",
                at_ms,
                {"snapshot_id": snapshot_id, "status": snapshot.status},
            )
        return AdmissionDecision(
            True,
            "SNAPSHOT_ADMITTED",
            "use_snapshot_for_mvcc_reads",
            "snapshot fence and retention registration are valid",
            at_ms,
            {"snapshot_id": snapshot_id, "xmin": snapshot.xmin},
        )

    def admit_connection(self, connection: ConnectionInfo, at_ms: int) -> AdmissionDecision:
        if connection.snapshot_id is None:
            return AdmissionDecision(
                False,
                "NO_SNAPSHOT_TOKEN",
                "create_fresh_snapshot",
                "connection has no cached snapshot",
                at_ms,
                {"connection_id": connection.connection_id},
            )
        return self.admit(
            connection.snapshot_id,
            connection.term,
            connection.current_primary_id,
            at_ms,
        )


class WatermarkCoordinator:
    def __init__(self, config: Optional[ValidatorConfig] = None) -> None:
        self.config = config or ValidatorConfig()
        self.snapshots = SnapshotRegistry(
            "snapshot_registry",
            self.config.snapshot_max_entries,
            self.config.snapshot_max_bytes,
        )
        self.feedback = FeedbackRegistry(
            "replica_feedback",
            self.config.feedback_max_entries,
            self.config.feedback_max_bytes,
        )
        self.watermarks = WatermarkRegistry(
            "freeze_watermarks",
            self.config.watermark_max_entries,
            self.config.watermark_max_bytes,
        )
        self.queue = BoundedDeadTupleQueue(
            self.config.queue_max_entries,
            self.config.queue_max_bytes,
        )
        self.cluster = ClusterTopology()
        self.events: list[dict[str, Any]] = []
        self.last_watermark: Optional[dict[str, Any]] = None
        self._lock = threading.RLock()

    def event(self, code: str, at_ms: int, **details: Any) -> dict[str, Any]:
        event = {"at_ms": at_ms, "code": code, **details}
        self.events.append(event)
        return event

    def add_snapshot(self, snapshot: Snapshot) -> int:
        return self.snapshots.add(snapshot)

    def close_snapshot(
        self,
        snapshot_id: str,
        at_ms: int,
        reason: str,
        status: str = SnapshotStatus.CLOSED.value,
    ) -> Optional[Snapshot]:
        snapshot = self.snapshots.get(snapshot_id)
        if snapshot is None:
            return None
        updated = dataclasses.replace(
            snapshot,
            status=status,
            closed_at_ms=at_ms,
            close_reason=reason,
            heartbeat_at_ms=max(snapshot.heartbeat_at_ms, at_ms),
        )
        self.snapshots.put(snapshot_id, updated)
        self.event("snapshot_closed", at_ms, snapshot_id=snapshot_id, reason=reason, status=status)
        return updated

    def update_snapshot_status(
        self,
        snapshot_id: str,
        status: str,
        at_ms: int,
        reason: str,
    ) -> Optional[Snapshot]:
        snapshot = self.snapshots.get(snapshot_id)
        if snapshot is None:
            return None
        updated = dataclasses.replace(
            snapshot,
            status=status,
            heartbeat_at_ms=at_ms,
            close_reason=reason if status in {SnapshotStatus.CLOSED.value, SnapshotStatus.FENCED.value} else snapshot.close_reason,
        )
        self.snapshots.put(snapshot_id, updated)
        self.event("snapshot_status_changed", at_ms, snapshot_id=snapshot_id, status=status, reason=reason)
        return updated

    def active_snapshots(self) -> list[Snapshot]:
        return [
            snapshot
            for snapshot in self.snapshots.values()
            if snapshot.status in {
                SnapshotStatus.ACTIVE.value,
                SnapshotStatus.RENEWED.value,
                SnapshotStatus.DISCONNECTED_GRACE.value,
            }
        ]

    def valid_feedback(self, now_ms: int) -> list[FeedbackRecord]:
        return [
            record
            for record in self.feedback.values()
            if record.status in {"current", "lagging", "caught_up"}
            and now_ms - record.heartbeat_at_ms <= self.config.feedback_heartbeat_timeout_ms
        ]

    def compute_watermark(
        self,
        now_ms: int,
        current_xid: Xid,
        *,
        database_id: str = "orders",
    ) -> dict[str, Any]:
        with self._lock:
            snapshots = self.active_snapshots()
            feedback_records = self.valid_feedback(now_ms)

            transaction_xids: list[Xid] = []
            session_xids: list[Xid] = []
            all_snapshot_xids: list[Xid] = []
            for snapshot in snapshots:
                all_snapshot_xids.append(snapshot.xmin)
                if snapshot.kind == "disconnected_session":
                    session_xids.append(snapshot.xmin)
                else:
                    transaction_xids.append(snapshot.xmin)

            feedback_xids = [record.feedback_xmin for record in feedback_records]
            retention_xid = min_xid(all_snapshot_xids + feedback_xids) or current_xid
            freeze_limit = retention_xid.retreat(self.config.freeze_min_age)
            reclaim_horizon = retention_xid

            database_record = self.watermarks.get(f"db:{database_id}")
            datfrozen_xid = database_record.frozen_xid if database_record else retention_xid
            wrap_age = current_xid.full - datfrozen_xid.full
            write_available = (
                wrap_age < self.config.freeze_max_age
                and current_xid.full > datfrozen_xid.full
            )

            source_ids = {
                "snapshots": [snapshot.snapshot_id for snapshot in snapshots],
                "feedback": [record.replica_id for record in feedback_records],
            }
            explanation = [
                f"canonical full-XID minimum from {len(snapshots)} active snapshot(s) and {len(feedback_records)} feedback record(s)",
                f"oldest retention horizon is {retention_xid} (epoch-aware, not raw uint32 minimum)",
                f"freeze cutoff retreats {self.config.freeze_min_age} XIDs to {freeze_limit}",
                f"database frozen horizon {datfrozen_xid} has wrap age {wrap_age} against current {current_xid}",
                "reclamation uses per-version MVCC visibility in addition to the conservative horizon",
            ]
            fingerprint_material = {
                "retention": retention_xid,
                "freeze_limit": freeze_limit,
                "current": current_xid,
                "sources": source_ids,
            }
            fingerprint = hashlib.sha256(
                canonical_json(fingerprint_material).encode("utf-8")
            ).hexdigest()[:16]

            watermark = {
                "computed_at_ms": now_ms,
                "current_xid": current_xid,
                "oldest_transaction_xmin": min_xid(transaction_xids),
                "oldest_session_xmin": min_xid(session_xids),
                "oldest_feedback_xmin": min_xid(feedback_xids),
                "retention_xmin": retention_xid,
                "freeze_limit": freeze_limit,
                "reclaim_horizon": reclaim_horizon,
                "datfrozen_xid": datfrozen_xid,
                "wrap_age": wrap_age,
                "freeze_max_age": self.config.freeze_max_age,
                "write_available": write_available,
                "sources": source_ids,
                "explanation": explanation,
                "fingerprint": fingerprint,
            }
            self.last_watermark = watermark
            self.event("watermark_converged", now_ms, fingerprint=fingerprint, retention=retention_xid)
            return watermark

    def run_vacuum(
        self,
        storage: Any,
        commit_log: Any,
        watermark: dict[str, Any],
        at_ms: int,
        phase: str,
    ) -> dict[str, Any]:
        with self._lock:
            roots = self.active_snapshots()
            freeze_limit: Xid = watermark["freeze_limit"]
            current_xid: Xid = watermark["current_xid"]
            frozen_ids: list[str] = []
            reclaimed_ids: list[str] = []
            preserved: list[dict[str, Any]] = []
            queued_ids: list[str] = []

            for version in storage.all_versions():
                if version.removed:
                    continue
                if (
                    not version.frozen
                    and not is_frozen_xid(version.xmin)
                    and version.xmin.value >= 3
                    and commit_log.is_committed(version.xmin)
                    and version.xmin.full < freeze_limit.full
                ):
                    version.original_xmin = version.xmin
                    version.frozen = True
                    version.xmin = frozen_xid()
                    frozen_ids.append(version.version_id)

            dead_versions = [
                version
                for version in storage.all_versions()
                if not version.removed
                and version.xmax is not None
                and commit_log.is_committed(version.xmax)
            ]
            for version in dead_versions:
                candidate = DeadTupleCandidate(
                    candidate_id=f"dead-{version.version_id}",
                    version_id=version.version_id,
                    relation_id=version.relation_id,
                    key=version.key,
                    xmin=version.original_xmin or version.xmin,
                    xmax=version.xmax,
                    reason="committed update or delete creates a dead tuple version",
                    enqueued_at_ms=at_ms,
                )
                self.queue.upsert(candidate)
                queued_ids.append(candidate.candidate_id)

            for candidate in list(self.queue.all()):
                version = storage.get_version(candidate.version_id)
                if version is None or version.removed:
                    self.queue.discard(candidate.candidate_id)
                    continue
                visible_to = [
                    snapshot.snapshot_id
                    for snapshot in roots
                    if tuple_version_visible(version, snapshot, commit_log)
                ]
                if visible_to:
                    preserved.append(
                        {
                            "version_id": version.version_id,
                            "key": version.key,
                            "visible_to": visible_to,
                        }
                    )
                    continue
                storage.remove_version(
                    version.version_id,
                    at_ms,
                    "safe_watermark_visibility_gc",
                )
                self.queue.discard(candidate.candidate_id)
                reclaimed_ids.append(version.version_id)

            for relation in storage.relations.values():
                self.watermarks.advance(
                    f"rel:{relation.database_id}:{relation.relation_id}",
                    freeze_limit,
                    at_ms,
                    phase,
                    kind="relation_freeze_watermark",
                    database_id=relation.database_id,
                    relation_id=relation.relation_id,
                    cutoff=freeze_limit,
                    history_limit=self.config.history_limit,
                    allowed=current_xid,
                )
                relation.frozen_xid = freeze_limit

            for database in storage.databases.values():
                self.watermarks.advance(
                    f"db:{database.database_id}",
                    freeze_limit,
                    at_ms,
                    phase,
                    kind="database_freeze_watermark",
                    database_id=database.database_id,
                    cutoff=freeze_limit,
                    history_limit=self.config.history_limit,
                    allowed=current_xid,
                )
                database.frozen_xid = freeze_limit

            result = {
                "phase": phase,
                "at_ms": at_ms,
                "frozen_version_ids": frozen_ids,
                "reclaimed_version_ids": reclaimed_ids,
                "preserved_versions": preserved,
                "queued_candidate_ids": queued_ids,
                "queue_depth_after": len(self.queue),
                "root_snapshot_ids": [snapshot.snapshot_id for snapshot in roots],
                "freeze_limit": freeze_limit,
                "watermark_fingerprint": watermark["fingerprint"],
            }
            event_details = {
                key: value
                for key, value in result.items()
                if key not in {"freeze_limit", "at_ms"}
            }
            self.event("vacuum_completed", at_ms, **event_details)
            return result

    def memory_report(self) -> dict[str, Any]:
        reports = {
            "snapshots": self.snapshots.report(),
            "freeze_watermarks": self.watermarks.report(),
            "dead_tuple_queue": self.queue.report(),
            "replica_feedback": self.feedback.report(),
        }
        categories = list(reports.values())
        reports["total_used_bytes"] = sum(item["used_bytes"] for item in categories)
        reports["total_limit_bytes"] = sum(item["limit_bytes"] for item in categories)
        reports["within_budget"] = all(item["within_budget"] for item in categories)
        return reports

    def safe_read(
        self,
        storage: Any,
        commit_log: Any,
        snapshot: Snapshot,
        relation_id: str,
        key: str,
    ) -> Any:
        with self._lock:
            if snapshot.status not in {
                SnapshotStatus.ACTIVE.value,
                SnapshotStatus.RENEWED.value,
                SnapshotStatus.DISCONNECTED_GRACE.value,
            }:
                from .models import SnapshotFencedError

                raise SnapshotFencedError(
                    "read snapshot is not part of the active retention set",
                    {"snapshot_id": snapshot.snapshot_id, "status": snapshot.status},
                )
            return storage.read(snapshot, commit_log, relation_id, key)
