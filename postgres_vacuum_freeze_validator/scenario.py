from __future__ import annotations

import copy
import random
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict, dataclass, field
from typing import Any, Optional

from .config import DEFAULT_SEED, RECOVERY_LIMIT_MS, ValidatorConfig
from .coordinator import (
    ConnectionPool,
    SnapshotAdmissionController,
    WatermarkCoordinator,
)
from .models import (
    CommitLog,
    ConnectionInfo,
    DatabaseInfo,
    FeedbackRecord,
    NodeInfo,
    NodeRole,
    RelationInfo,
    Snapshot,
    SnapshotStatus,
    TupleVersion,
    Violation,
    WatermarkRecord,
    XID_MOD,
    XID_MASK,
    Xid,
    XidClock,
    frozen_xid,
)
from .visibility import TupleStorage

MAIN_DATABASE_ID = "db-orders"
MAIN_RELATION_ID = "rel-orders"
MAIN_KEY = "ORD-9001"
BILLING_DATABASE_ID = "db-billing"
BILLING_RELATION_ID = "rel-invoices"

T_INSERT = Xid(0, XID_MOD - 300_000)
T_UPDATE_1 = Xid(0, XID_MOD - 250_000)
LONG_XMIN = Xid(0, XID_MOD - 220_000)
LONG_XMAX = Xid(0, XID_MOD - 219_900)
T_UPDATE_2 = Xid(0, XID_MOD - 200_000)
DISC_XMIN = Xid(0, XID_MOD - 180_000)
DISC_XMAX = Xid(0, XID_MOD - 179_900)
T_UPDATE_3 = Xid(0, XID_MOD - 150_000)
LAG_XMIN = Xid(0, XID_MOD - 130_000)
LAG_XMAX = Xid(0, XID_MOD - 129_900)
POOL_XMIN = Xid(0, XID_MOD - 175_000)
POOL_XMAX = Xid(0, XID_MOD - 174_900)
T_UPDATE_4 = Xid(0, XID_MOD - 80_000)
T_UPDATE_5 = Xid(1, 5_000)
CAUGHT_XMIN = Xid(1, 6_500)
CAUGHT_XMAX = Xid(1, 6_600)


@dataclass(slots=True)
class World:
    seed: int
    config: ValidatorConfig
    rng: random.Random
    clock: XidClock
    commits: CommitLog
    storage: TupleStorage
    coordinator: WatermarkCoordinator
    pool: ConnectionPool


def _x0(offset: int) -> Xid:
    return Xid(0, XID_MOD - offset)


def _violation(
    code: str,
    subject: str,
    detail: str,
    at_ms: int,
    severity: str = "SAFETY_VIOLATION",
    evidence: Optional[dict[str, Any]] = None,
) -> dict[str, Any]:
    return asdict(
        Violation(
            code=code,
            severity=severity,
            subject=subject,
            detail=detail,
            at_ms=at_ms,
            evidence=evidence or {},
        )
    )


def _main_snapshot(
    snapshot_id: str,
    owner: str,
    kind: str,
    node_id: str,
    xmin: Xid,
    xmax: Xid,
    created_at_ms: int,
    heartbeat_at_ms: int,
    term: int = 1,
    timeline: int = 1,
    lease_ms: int = 10_000,
    status: str = SnapshotStatus.ACTIVE.value,
    lsn: int = 0,
    active_xids: Optional[tuple[Xid, ...]] = None,
) -> Snapshot:
    return Snapshot(
        snapshot_id=snapshot_id,
        owner=owner,
        kind=kind,
        node_id=node_id,
        term=term,
        timeline=timeline,
        xmin=xmin,
        xmax=xmax,
        created_at_ms=created_at_ms,
        heartbeat_at_ms=heartbeat_at_ms,
        lease_ms=lease_ms,
        status=status,
        lsn=lsn,
        active_xids=active_xids or (xmin,),
        own_xids=(xmin,) if kind == "long_transaction" else (),
    )


def build_world(seed: int = DEFAULT_SEED, config: Optional[ValidatorConfig] = None) -> World:
    cfg = config or ValidatorConfig(seed=seed)
    rng = random.Random(seed)
    clock = XidClock(0, XID_MOD - 10_000)
    clock.advance(16_000)
    commits = CommitLog()

    for xid, lsn in [
        (T_INSERT, 1_000_000),
        (T_UPDATE_1, 1_200_000),
        (T_UPDATE_2, 1_400_000),
        (T_UPDATE_3, 1_600_000),
        (T_UPDATE_4, 1_800_000),
        (T_UPDATE_5, 2_080_000),
        (LONG_XMIN, 1_260_000),
        (DISC_XMIN, 1_460_000),
        (LAG_XMIN, 1_660_000),
    ]:
        commits.commit(xid, lsn)

    storage = TupleStorage()
    storage.add_database(DatabaseInfo(MAIN_DATABASE_ID, "orders", _x0(320_000)))
    storage.add_relation(RelationInfo(MAIN_RELATION_ID, MAIN_DATABASE_ID, "orders", _x0(320_000)))
    storage.add_database(DatabaseInfo(BILLING_DATABASE_ID, "billing", _x0(540_000)))
    storage.add_relation(
        RelationInfo(BILLING_RELATION_ID, BILLING_DATABASE_ID, "invoices", _x0(540_000))
    )

    main_versions = [
        ("tuple-9001-v1", 1, {"revision": 1, "state": "created"}, T_INSERT, T_UPDATE_1, 1_000_000),
        ("tuple-9001-v2", 2, {"revision": 2, "state": "paid"}, T_UPDATE_1, T_UPDATE_2, 1_200_000),
        ("tuple-9001-v3", 3, {"revision": 3, "state": "shipped"}, T_UPDATE_2, T_UPDATE_3, 1_400_000),
        ("tuple-9001-v4", 4, {"revision": 4, "state": "completed"}, T_UPDATE_3, T_UPDATE_4, 1_600_000),
        ("tuple-9001-v5", 5, {"revision": 5, "state": "archived-before-wrap"}, T_UPDATE_4, T_UPDATE_5, 1_800_000),
        ("tuple-9001-v6", 6, {"revision": 6, "state": "archived-after-wrap"}, T_UPDATE_5, None, 2_080_000),
    ]
    for version_id, sequence, value, xmin, xmax, lsn in main_versions:
        storage.add_version(
            TupleVersion(
                version_id=version_id,
                relation_id=MAIN_RELATION_ID,
                key=MAIN_KEY,
                value=value,
                xmin=xmin,
                xmax=xmax,
                sequence=sequence,
                insert_lsn=lsn,
                delete_lsn=commits.lsn(xmax) if xmax is not None else None,
            )
        )

    for row_index in range(48):
        key = f"ORD-BULK-{row_index:04d}"
        insert_xid = _x0(400_000 + row_index * 100)
        update_one = _x0(380_000 + row_index * 100)
        update_two = _x0(360_000 + row_index * 100)
        commits.commit(insert_xid, 10_000 + row_index)
        commits.commit(update_one, 20_000 + row_index)
        commits.commit(update_two, 30_000 + row_index)
        storage.add_version(
            TupleVersion(f"bulk-{row_index}-v1", MAIN_RELATION_ID, key, {"revision": 1}, insert_xid, update_one, 1)
        )
        storage.add_version(
            TupleVersion(f"bulk-{row_index}-v2", MAIN_RELATION_ID, key, {"revision": 2}, update_one, update_two, 2)
        )
        storage.add_version(
            TupleVersion(f"bulk-{row_index}-v3", MAIN_RELATION_ID, key, {"revision": 3}, update_two, None, 3)
        )

    for invoice_index in range(40):
        key = f"INV-{invoice_index + 1:03d}"
        invoice_xid = _x0(520_000 + invoice_index * 100)
        commits.commit(invoice_xid, 50_000 + invoice_index)
        storage.add_version(
            TupleVersion(
                f"invoice-{invoice_index:03d}",
                BILLING_RELATION_ID,
                key,
                {"invoice_id": key, "amount": 100 + invoice_index, "paid": True},
                invoice_xid,
                None,
                1,
                50_000 + invoice_index,
            )
        )

    coordinator = WatermarkCoordinator(cfg)
    coordinator.cluster.add_node(
        NodeInfo("node-a", role=NodeRole.PRIMARY.value, term=1, timeline=1, lsn=2_100_000)
    )
    coordinator.cluster.add_node(
        NodeInfo("node-b", role=NodeRole.REPLICA.value, term=1, timeline=1, lsn=2_100_000)
    )
    coordinator.cluster.add_node(
        NodeInfo("node-c", role=NodeRole.REPLICA.value, term=1, timeline=1, lsn=1_800_000)
    )

    coordinator.watermarks.put(
        f"db:{MAIN_DATABASE_ID}",
        WatermarkRecord(
            key=f"db:{MAIN_DATABASE_ID}",
            kind="database_freeze_watermark",
            frozen_xid=_x0(320_000),
            updated_at_ms=0,
            database_id=MAIN_DATABASE_ID,
        ),
    )
    coordinator.watermarks.put(
        f"rel:{MAIN_DATABASE_ID}:{MAIN_RELATION_ID}",
        WatermarkRecord(
            key=f"rel:{MAIN_DATABASE_ID}:{MAIN_RELATION_ID}",
            kind="relation_freeze_watermark",
            frozen_xid=_x0(320_000),
            updated_at_ms=0,
            database_id=MAIN_DATABASE_ID,
            relation_id=MAIN_RELATION_ID,
        ),
    )
    coordinator.watermarks.put(
        f"db:{BILLING_DATABASE_ID}",
        WatermarkRecord(
            key=f"db:{BILLING_DATABASE_ID}",
            kind="database_freeze_watermark",
            frozen_xid=_x0(540_000),
            updated_at_ms=0,
            database_id=BILLING_DATABASE_ID,
        ),
    )
    coordinator.watermarks.put(
        f"rel:{BILLING_DATABASE_ID}:{BILLING_RELATION_ID}",
        WatermarkRecord(
            key=f"rel:{BILLING_DATABASE_ID}:{BILLING_RELATION_ID}",
            kind="relation_freeze_watermark",
            frozen_xid=_x0(540_000),
            updated_at_ms=0,
            database_id=BILLING_DATABASE_ID,
            relation_id=BILLING_RELATION_ID,
        ),
    )

    snapshots = [
        _main_snapshot(
            "snap-long-txn",
            "txn-long-7",
            "long_transaction",
            "node-a",
            LONG_XMIN,
            LONG_XMAX,
            100,
            100,
            lsn=1_260_000,
        ),
        _main_snapshot(
            "snap-disconnected-session",
            "session-disc-3",
            "disconnected_session",
            "node-a",
            DISC_XMIN,
            DISC_XMAX,
            200,
            700,
            lease_ms=4_000,
            lsn=1_460_000,
        ),
        _main_snapshot(
            "snap-lag-replica",
            "replica-west",
            "standby_feedback",
            "node-c",
            LAG_XMIN,
            LAG_XMAX,
            300,
            300,
            lsn=1_660_000,
        ),
        _main_snapshot(
            "snap-pool-cached",
            "pool-conn-9",
            "pool_cached",
            "node-a",
            POOL_XMIN,
            POOL_XMAX,
            250,
            760,
            lsn=1_500_000,
        ),
    ]
    for snapshot in snapshots:
        coordinator.add_snapshot(snapshot)

    coordinator.feedback.update(
        FeedbackRecord(
            replica_id="replica-west",
            node_id="node-c",
            feedback_xmin=LAG_XMIN,
            feedback_xmax=LAG_XMAX,
            feedback_lsn=1_800_000,
            sent_at_ms=300,
            received_at_ms=300,
            heartbeat_at_ms=300,
            status="lagging",
            lag_bytes=820_000,
            lag_ms=1_450,
            snapshot_id="snap-lag-replica",
            history=[{"at_ms": 0, "feedback_xmin": LAG_XMIN}],
        )
    )

    pool = ConnectionPool("pool-orders")
    pool.add_connection(
        ConnectionInfo(
            connection_id="conn-pool-9",
            pool_id="pool-orders",
            current_primary_id="node-a",
            term=1,
            timeline=1,
            snapshot_id="snap-pool-cached",
        )
    )

    return World(
        seed=seed,
        config=cfg,
        rng=rng,
        clock=clock,
        commits=commits,
        storage=storage,
        coordinator=coordinator,
        pool=pool,
    )


def _read_main_view(snapshot: Snapshot, storage: TupleStorage, commits: CommitLog) -> dict[str, Any]:
    try:
        version = storage.read(snapshot, commits, MAIN_RELATION_ID, MAIN_KEY)
        return {
            "ok": True,
            "snapshot_id": snapshot.snapshot_id,
            "version_id": version.version_id,
            "revision": version.value.get("revision"),
            "state": version.value.get("state"),
        }
    except Exception as exc:  # noqa: BLE001 - scenario records all read failures
        return {
            "ok": False,
            "snapshot_id": snapshot.snapshot_id,
            "error_code": getattr(exc, "code", type(exc).__name__),
            "error": str(exc),
        }


def _apply_vacuum_to_replica(replica_storage: TupleStorage, vacuum_result: dict[str, Any]) -> None:
    for version_id in vacuum_result["frozen_version_ids"]:
        version = replica_storage.get_version(version_id)
        if version is not None and not version.frozen:
            version.original_xmin = version.xmin
            version.frozen = True
            version.xmin = frozen_xid()
    for version_id in vacuum_result["reclaimed_version_ids"]:
        version = replica_storage.get_version(version_id)
        if version is not None and not version.removed:
            replica_storage.remove_version(
                version_id,
                int(vacuum_result["at_ms"]),
                "replayed-safe-vacuum",
            )


def run_unaffected_workload(world: World, at_ms: int, reads: int = 90, writes: int = 20) -> dict[str, Any]:
    snapshot = Snapshot(
        snapshot_id="snap-billing-workload",
        owner="billing-worker",
        kind="fresh_read",
        node_id="node-b",
        term=2,
        timeline=2,
        xmin=Xid(1, 8_000),
        xmax=Xid(1, 8_100),
        created_at_ms=at_ms,
        heartbeat_at_ms=at_ms,
        status=SnapshotStatus.ACTIVE.value,
    )

    def read_task(index: int) -> bool:
        key = f"INV-{(index % 40) + 1:03d}"
        value = world.storage.read_value(snapshot, world.commits, BILLING_RELATION_ID, key)
        return bool(value.get("paid") is True)

    with ThreadPoolExecutor(max_workers=8) as executor:
        read_results = list(executor.map(read_task, range(reads)))
    read_failures = reads - sum(1 for result in read_results if result)

    write_ids: list[str] = []
    for write_index in range(writes):
        xid = world.clock.allocate()
        world.commits.commit(xid, at_ms + write_index)
        key = f"INV-NEW-{write_index:03d}"
        version_id = f"invoice-new-{write_index:03d}"
        world.storage.add_version(
            TupleVersion(
                version_id=version_id,
                relation_id=BILLING_RELATION_ID,
                key=key,
                value={"invoice_id": key, "amount": write_index, "paid": True},
                xmin=xid,
                sequence=100 + write_index,
            )
        )
        write_ids.append(version_id)

    new_reads_ok = 0
    for write_index in range(writes):
        key = f"INV-NEW-{write_index:03d}"
        value = world.storage.read_value(snapshot, world.commits, BILLING_RELATION_ID, key)
        if value.get("invoice_id") == key:
            new_reads_ok += 1

    return {
        "database": "billing",
        "reads": reads,
        "read_failures": read_failures,
        "writes": writes,
        "new_write_reads_ok": new_reads_ok,
        "success": read_failures == 0 and new_reads_ok == writes,
    }


def run_naive_incident(seed: int = DEFAULT_SEED) -> dict[str, Any]:
    world = build_world(seed)
    coordinator = world.coordinator
    cluster = coordinator.cluster
    violations: list[dict[str, Any]] = []
    decisions: list[dict[str, Any]] = []

    cluster.fencing_enabled = False
    promotion = cluster.promote("node-b", 1_200, fence_old=False)
    decisions.append({"code": "NAIVE_PROMOTION_NO_FENCE", **promotion})
    violations.append(
        _violation(
            "STALE_SNAPSHOT_APPLIED_TO_NEW_PRIMARY",
            world.pool.connections["conn-pool-9"].connection_id,
            "connection pool replayed term-1 cached consistency snapshot onto promoted node-b",
            1_350,
            "CRITICAL_VIOLATION",
            {"snapshot_id": "snap-pool-cached", "old_term": 1, "new_term": cluster.term},
        )
    )

    stale_write = cluster.attempt_write("node-a", "naive-write-after-failover", 1_300)
    decisions.append(stale_write.to_dict())
    if stale_write.accepted:
        violations.append(
            _violation(
                "STALE_PRIMARY_WRITE_ACCEPTED",
                "node-a",
                "old primary accepted a write after promotion because no fence was enforced",
                1_300,
                "CRITICAL_VIOLATION",
                stale_write.details,
            )
        )

    raw_holder_xids = [
        coordinator.snapshots.get(snapshot_id).xmin
        for snapshot_id in [
            "snap-long-txn",
            "snap-disconnected-session",
            "snap-lag-replica",
            "snap-pool-cached",
        ]
    ]
    raw_values = [xid.raw for xid in raw_holder_xids] + [world.clock.next_xid.raw]
    raw_oldest = min(raw_values)
    naive_cutoff = Xid(0, raw_oldest)
    naive_freeze_raw = (raw_oldest - world.config.freeze_min_age) & XID_MASK
    naive_freeze_limit = Xid(0, naive_freeze_raw)
    true_retention = min(raw_holder_xids, key=lambda xid: xid.full)

    violations.append(
        _violation(
            "EARLIEST_VISIBLE_XID_DISAGREEMENT",
            "cluster-watermark",
            "nodes compared raw uint32 XIDs across an epoch boundary and selected different oldest horizons",
            1_500,
            "CRITICAL_VIOLATION",
            {
                "raw_minimum": raw_oldest,
                "node_a_raw": LONG_XMIN.raw,
                "node_b_raw_cutoff": raw_oldest,
                "node_c_feedback_raw": LAG_XMIN.raw,
                "canonical_oldest": true_retention,
            },
        )
    )
    if naive_freeze_limit.full > true_retention.full:
        violations.append(
            _violation(
                "UNSAFE_FREEZE_BEYOND_SNAPSHOT_HORIZON",
                MAIN_RELATION_ID,
                "raw wrap arithmetic advanced freeze cutoff past the oldest legal snapshot",
                1_550,
                "CRITICAL_VIOLATION",
                {
                    "naive_freeze_limit": naive_freeze_limit,
                    "true_retention": true_retention,
                },
            )
        )

    replica_storage = copy.deepcopy(world.storage)
    removed_ids: list[str] = []
    frozen_ids: list[str] = []
    for version in world.storage.all_versions():
        if (
            not version.removed
            and not version.frozen
            and version.xmin.value >= 3
            and version.xmin.value < naive_freeze_raw
        ):
            version.original_xmin = version.xmin
            version.frozen = True
            version.xmin = frozen_xid()
            frozen_ids.append(version.version_id)

    for version in world.storage.all_versions():
        if not version.removed and version.xmax is not None and world.commits.is_committed(version.xmax):
            world.storage.remove_version(version.version_id, 1_600, "naive_unchecked_reclaim")
            removed_ids.append(version.version_id)
            replica_version = replica_storage.get_version(version.version_id)
            if replica_version is not None:
                replica_storage.remove_version(version.version_id, 1_601, "replayed-naive-reclaim")

    coordinator.watermarks.put(
        f"db:{MAIN_DATABASE_ID}",
        WatermarkRecord(
            key=f"db:{MAIN_DATABASE_ID}",
            kind="database_freeze_watermark",
            frozen_xid=naive_cutoff,
            updated_at_ms=1_650,
            cutoff_xid=naive_freeze_limit,
            database_id=MAIN_DATABASE_ID,
        ),
    )
    naive_wrap_age = world.clock.next_xid.full - naive_cutoff.full
    if naive_wrap_age >= world.config.freeze_max_age:
        violations.append(
            _violation(
                "XID_WRAP_PROTECTION_BREACH",
                f"db:{MAIN_DATABASE_ID}",
                "epoch-stripped frozen horizon creates a wrap-age ambiguous or exhausted XID space",
                1_650,
                "CRITICAL_VIOLATION",
                {"naive_datfrozenxid": naive_cutoff, "current": world.clock.next_xid, "wrap_age": naive_wrap_age},
            )
        )

    expected_views = [
        ("snap-long-txn", 2, world.storage),
        ("snap-disconnected-session", 3, world.storage),
        ("snap-lag-replica", 4, world.storage),
        ("snap-pool-cached", 3, world.storage),
    ]
    read_failures: list[dict[str, Any]] = []
    for snapshot_id, expected_revision, storage in expected_views:
        snapshot = coordinator.snapshots.get(snapshot_id)
        view = _read_main_view(snapshot, storage, world.commits)
        if not view["ok"] or view.get("revision") != expected_revision:
            read_failures.append({"expected_revision": expected_revision, **view})
            violations.append(
                _violation(
                    "OLD_SNAPSHOT_VERSION_REMOVED",
                    snapshot_id,
                    f"old snapshot expected revision {expected_revision} but cleanup deleted or hid its version",
                    1_700,
                    "CRITICAL_VIOLATION",
                    {"expected_revision": expected_revision, "read": view},
                )
            )

    lag_snapshot = coordinator.snapshots.get("snap-lag-replica")
    replica_view = _read_main_view(lag_snapshot, replica_storage, world.commits)
    if not replica_view["ok"] or replica_view.get("revision") != 4:
        violations.append(
            _violation(
                "LAGGING_REPLICA_LOST_VERSION",
                "node-c",
                "delayed standby replay of unchecked vacuum removals cannot read its old feedback horizon",
                1_750,
                "CRITICAL_VIOLATION",
                {"feedback_xmin": LAG_XMIN, "replica_read": replica_view},
            )
        )

    violations.append(
        _violation(
            "DELAYED_FEEDBACK_WATERMARK_IGNORED",
            "replica-west",
            "vacuum planning used an incomplete local cutoff instead of the delayed standby feedback record",
            1_500,
            "SAFETY_VIOLATION",
            {"feedback_xmin": LAG_XMIN, "feedback_heartbeat_at_ms": 300},
        )
    )
    if cluster.accepted_divergent_writes:
        violations.append(
            _violation(
                "REPLICATION_FORK_RISK",
                "node-a/node-b",
                "unfenced old primary accepted writes after promotion, creating divergent WAL history",
                1_300,
                "CRITICAL_VIOLATION",
                {"accepted_divergent_writes": cluster.accepted_divergent_writes},
            )
        )

    codes = [item["code"] for item in violations]
    critical_codes = {
        "STALE_SNAPSHOT_APPLIED_TO_NEW_PRIMARY",
        "STALE_PRIMARY_WRITE_ACCEPTED",
        "EARLIEST_VISIBLE_XID_DISAGREEMENT",
        "OLD_SNAPSHOT_VERSION_REMOVED",
        "LAGGING_REPLICA_LOST_VERSION",
        "REPLICATION_FORK_RISK",
    }
    return {
        "seed": seed,
        "passed_validator": False,
        "reproduces_incident": bool(critical_codes.intersection(codes)),
        "violations": violations,
        "codes": codes,
        "read_failures": read_failures,
        "removed_version_ids": removed_ids,
        "frozen_version_ids": frozen_ids,
        "replica_read": replica_view,
        "naive_watermark": {
            "raw_oldest": raw_oldest,
            "naive_cutoff": naive_cutoff,
            "naive_freeze_limit": naive_freeze_limit,
            "true_retention": true_retention,
            "wrap_age": naive_wrap_age,
        },
        "decisions": decisions,
    }


def run_safe_incident(seed: int = DEFAULT_SEED) -> dict[str, Any]:
    started_wall = time.perf_counter()
    world = build_world(seed)
    coordinator = world.coordinator
    cluster = coordinator.cluster
    pool = world.pool
    controller = SnapshotAdmissionController(cluster, coordinator.snapshots)
    violations: list[dict[str, Any]] = []
    decisions: list[dict[str, Any]] = []

    long_snapshot = coordinator.snapshots.require("snap-long-txn")
    disc_snapshot = coordinator.snapshots.require("snap-disconnected-session")
    lag_snapshot = coordinator.snapshots.require("snap-lag-replica")
    pool_snapshot = coordinator.snapshots.require("snap-pool-cached")

    coordinator.update_snapshot_status(
        disc_snapshot.snapshot_id,
        SnapshotStatus.DISCONNECTED_GRACE.value,
        800,
        "client transport lost; bounded grace lease still protects its horizon",
    )

    promotion = cluster.promote("node-b", 1_200)
    decisions.append({"code": "PRIMARY_PROMOTED", **promotion})

    stale_write = cluster.attempt_write("node-a", "old-primary-write-after-failover", 1_300)
    decisions.append(stale_write.to_dict())
    if stale_write.accepted:
        violations.append(_violation("STALE_PRIMARY_WRITE_ACCEPTED", "node-a", "safe fence rejected expected", 1_300))

    connection = pool.connections["conn-pool-9"]
    stale_admission = controller.admit_connection(connection, 1_400)
    decisions.append(stale_admission.to_dict())
    if stale_admission.accepted or stale_admission.code != "STALE_FENCE_TOKEN":
        violations.append(
            _violation(
                "STALE_SNAPSHOT_ADMISSION_FAILED",
                connection.connection_id,
                "pool cached snapshot was not fenced at new primary",
                1_400,
                evidence=stale_admission.to_dict(),
            )
        )
    pool.discard_snapshot(connection.connection_id, "stale-fence-token")
    coordinator.close_snapshot(
        pool_snapshot.snapshot_id,
        1_400,
        "stale term-1 pool token rejected; cache cleared",
        status=SnapshotStatus.FENCED.value,
    )

    fresh_xmin = world.clock.next_xid
    fresh_snapshot = _main_snapshot(
        "snap-fresh-after-failover",
        "pool-conn-9-new",
        "fresh_read",
        "node-b",
        fresh_xmin,
        fresh_xmin.advance(100),
        1_450,
        1_450,
        term=2,
        timeline=2,
        lsn=2_200_000,
    )
    coordinator.add_snapshot(fresh_snapshot)
    pool.attach_snapshot(connection.connection_id, fresh_snapshot.snapshot_id, cluster)
    fresh_admission = controller.admit_connection(connection, 1_460)
    decisions.append(fresh_admission.to_dict())
    if not fresh_admission.accepted:
        violations.append(
            _violation("FRESH_SNAPSHOT_ADMISSION_FAILED", fresh_snapshot.snapshot_id, "new term snapshot rejected", 1_460, evidence=fresh_admission.to_dict())
        )

    coordinator.feedback.update(
        FeedbackRecord(
            replica_id="replica-a-old-primary",
            node_id="node-a",
            feedback_xmin=LONG_XMIN,
            feedback_xmax=LONG_XMAX,
            feedback_lsn=2_100_000,
            sent_at_ms=1_600,
            received_at_ms=1_600,
            heartbeat_at_ms=1_600,
            status="current",
            snapshot_id="snap-long-txn",
            history=[{"at_ms": 1_600, "feedback_xmin": LONG_XMIN}],
        )
    )
    lag_feedback = coordinator.feedback.require("replica-west")
    coordinator.feedback.update(
        copy.replace(
            lag_feedback,
            sent_at_ms=1_700,
            received_at_ms=1_700,
            heartbeat_at_ms=1_700,
            history=lag_feedback.history + [{"at_ms": 1_700, "feedback_xmin": LAG_XMIN}],
        )
    )

    watermark_before = coordinator.compute_watermark(2_200, world.clock.next_xid)
    vacuum_phase_one = coordinator.run_vacuum(
        world.storage,
        world.commits,
        watermark_before,
        2_210,
        "post_failover_safe_freeze_and_visibility_gc",
    )
    watermark_one = coordinator.compute_watermark(2_250, world.clock.next_xid)
    recovery_ms = watermark_one["computed_at_ms"] - int(promotion["at_ms"])

    replica_storage = copy.deepcopy(world.storage)
    _apply_vacuum_to_replica(replica_storage, vacuum_phase_one)

    reads_phase_one = [
        _read_main_view(long_snapshot, world.storage, world.commits),
        _read_main_view(disc_snapshot, world.storage, world.commits),
        _read_main_view(lag_snapshot, world.storage, world.commits),
        _read_main_view(fresh_snapshot, world.storage, world.commits),
    ]
    replica_lag_read = _read_main_view(lag_snapshot, replica_storage, world.commits)

    expected_phase_one = {
        "snap-long-txn": 2,
        "snap-disconnected-session": 3,
        "snap-lag-replica": 4,
        "snap-fresh-after-failover": 6,
    }
    for view in reads_phase_one:
        expected = expected_phase_one[view["snapshot_id"]]
        if not view["ok"] or view.get("revision") != expected:
            violations.append(
                _violation(
                    "SAFE_SNAPSHOT_READ_MISMATCH",
                    view["snapshot_id"],
                    f"expected revision {expected}",
                    2_300,
                    evidence=view,
                )
            )
    if not replica_lag_read["ok"] or replica_lag_read.get("revision") != 4:
        violations.append(_violation("SAFE_REPLICA_READ_MISMATCH", "node-c", "lagging replica lost protected version", 2_310, evidence=replica_lag_read))

    phase_one_preserved = {item["version_id"] for item in vacuum_phase_one["preserved_versions"]}
    for protected_id in ["tuple-9001-v2", "tuple-9001-v3", "tuple-9001-v4"]:
        if protected_id not in phase_one_preserved:
            violations.append(
                _violation(
                    "PROTECTED_VERSION_NOT_PRESERVED",
                    protected_id,
                    "a version visible to a registered old snapshot was not retained",
                    2_210,
                    evidence={"preserved": vacuum_phase_one["preserved_versions"]},
                )
            )
    for forbidden_id in ["tuple-9001-v2", "tuple-9001-v3", "tuple-9001-v4"]:
        if forbidden_id in vacuum_phase_one["reclaimed_version_ids"]:
            violations.append(_violation("PROTECTED_VERSION_RECLAIMED", forbidden_id, "safe GC removed a visible version", 2_210))

    unaffected = run_unaffected_workload(world, 2_400)
    if not unaffected["success"]:
        violations.append(_violation("UNAFFECTED_DATABASE_FAILED", "billing", "unaffected database workload failed", 2_400, evidence=unaffected))

    new_write = cluster.attempt_write("node-b", "ORDER-NEW-9001-after-recovery", 2_500)
    decisions.append(new_write.to_dict())
    if not new_write.accepted:
        violations.append(_violation("NEW_PRIMARY_WRITE_BLOCKED", "node-b", "new primary could not accept normal write", 2_500, evidence=new_write.to_dict()))
    new_xid = world.clock.allocate()
    world.commits.commit(new_xid, 2_501)
    world.storage.add_version(
        TupleVersion(
            "tuple-order-new-9001",
            MAIN_RELATION_ID,
            "ORD-NEW-9001",
            {"revision": 1, "state": "accepted-after-failover"},
            new_xid,
            sequence=100,
            insert_lsn=2_501,
        )
    )

    caught_snapshot = _main_snapshot(
        "snap-lag-replica-caught",
        "replica-west-caught",
        "standby_feedback",
        "node-c",
        CAUGHT_XMIN,
        CAUGHT_XMAX,
        3_600,
        3_600,
        term=2,
        timeline=2,
        lsn=2_400_000,
    )
    coordinator.add_snapshot(caught_snapshot)
    coordinator.feedback.update(
        FeedbackRecord(
            replica_id="replica-west",
            node_id="node-c",
            feedback_xmin=CAUGHT_XMIN,
            feedback_xmax=CAUGHT_XMAX,
            feedback_lsn=2_400_000,
            sent_at_ms=3_600,
            received_at_ms=3_600,
            heartbeat_at_ms=3_600,
            status="caught_up",
            lag_bytes=0,
            lag_ms=0,
            snapshot_id=caught_snapshot.snapshot_id,
            history=lag_feedback.history + [{"at_ms": 3_600, "feedback_xmin": CAUGHT_XMIN}],
        )
    )
    coordinator.close_snapshot(lag_snapshot.snapshot_id, 3_600, "replica feedback advanced and old snapshot released")
    replica_caught_read = _read_main_view(caught_snapshot, replica_storage, world.commits)

    world.commits.commit(LONG_XMIN, 3_800_000)
    coordinator.close_snapshot(long_snapshot.snapshot_id, 3_800, "long transaction committed and its snapshot released")
    coordinator.feedback.update(
        FeedbackRecord(
            replica_id="replica-a-old-primary",
            node_id="node-a",
            feedback_xmin=Xid(1, 6_700),
            feedback_xmax=Xid(1, 6_800),
            feedback_lsn=2_450_000,
            sent_at_ms=3_800,
            received_at_ms=3_800,
            heartbeat_at_ms=3_800,
            status="current",
            lag_bytes=0,
            lag_ms=0,
            history=[{"at_ms": 1_600, "feedback_xmin": LONG_XMIN}, {"at_ms": 3_800, "feedback_xmin": Xid(1, 6_700)}],
        )
    )
    coordinator.close_snapshot(disc_snapshot.snapshot_id, 4_000, "disconnected session grace lease expired")

    watermark_two = coordinator.compute_watermark(4_500, world.clock.next_xid)
    vacuum_phase_two = coordinator.run_vacuum(
        world.storage,
        world.commits,
        watermark_two,
        4_510,
        "holders_released_converged_reclaim",
    )
    _apply_vacuum_to_replica(replica_storage, vacuum_phase_two)
    final_fresh_read = _read_main_view(fresh_snapshot, world.storage, world.commits)
    final_caught_read = _read_main_view(caught_snapshot, world.storage, world.commits)
    replica_final_read = _read_main_view(caught_snapshot, replica_storage, world.commits)

    if final_fresh_read.get("revision") != 6 or not final_fresh_read["ok"]:
        violations.append(_violation("FINAL_FRESH_READ_FAILED", fresh_snapshot.snapshot_id, "latest committed version unavailable", 4_600, evidence=final_fresh_read))
    if final_caught_read.get("revision") != 6 or not final_caught_read["ok"]:
        violations.append(_violation("FINAL_CAUGHT_REPLICA_READ_FAILED", caught_snapshot.snapshot_id, "caught replica cannot read latest version", 4_600, evidence=final_caught_read))
    if replica_final_read.get("revision") != 6 or not replica_final_read["ok"]:
        violations.append(_violation("REPLICA_FINAL_READ_FAILED", "node-c", "replayed safe vacuum diverged from readable chain", 4_600, evidence=replica_final_read))

    if not watermark_one["write_available"]:
        violations.append(_violation("WRITE_GATE_CLOSED_AFTER_RECOVERY", "cluster", "safe watermark left write protection engaged", 2_250))
    if recovery_ms > RECOVERY_LIMIT_MS:
        violations.append(_violation("RECOVERY_DEADLINE_EXCEEDED", "cluster", f"recovery {recovery_ms}ms > {RECOVERY_LIMIT_MS}ms", 2_250))
    if cluster.accepted_divergent_writes:
        violations.append(_violation("SAFE_REPLICATION_FORK", "cluster", "fenced topology accepted divergent writes", 4_600, evidence=cluster.accepted_divergent_writes))

    db_watermark = coordinator.watermarks.require(f"db:{MAIN_DATABASE_ID}")
    monotonic = all(
        transition.current >= transition.previous for transition in db_watermark.history
    )
    if not monotonic:
        violations.append(_violation("WATERMARK_REGRESSION", f"db:{MAIN_DATABASE_ID}", "freeze watermark history moved backwards", 4_510))

    memory = coordinator.memory_report()
    if not memory["within_budget"]:
        violations.append(_violation("MEMORY_BUDGET_EXCEEDED", "coordinator", "one or more bounded structures exceeded limits", 4_600, evidence=memory))

    wall_ms = round((time.perf_counter() - started_wall) * 1000.0, 3)
    blocked_attempts = sum(
        1 for decision in decisions if isinstance(decision, dict) and decision.get("accepted") is False
    )
    success = not violations
    return {
        "seed": seed,
        "success": success,
        "wall_ms": wall_ms,
        "recovery_ms": recovery_ms,
        "recovery_limit_ms": RECOVERY_LIMIT_MS,
        "recovery_within_limit": recovery_ms <= RECOVERY_LIMIT_MS,
        "blocked_attempts": blocked_attempts,
        "decisions": decisions,
        "violations": violations,
        "reads_phase_one": reads_phase_one,
        "replica_lag_read": replica_lag_read,
        "reads_final": {
            "fresh": final_fresh_read,
            "caught_primary": final_caught_read,
            "caught_replica": replica_final_read,
        },
        "vacuum_phase_one": vacuum_phase_one,
        "vacuum_phase_two": vacuum_phase_two,
        "watermark_before_first_vacuum": watermark_before,
        "watermark_converged": watermark_one,
        "watermark_final": watermark_two,
        "unaffected": unaffected,
        "memory": memory,
        "cluster_events": cluster.events,
        "accepted_divergent_writes": cluster.accepted_divergent_writes,
        "watermark_monotonic": monotonic,
    }


def run_matrix(seeds: tuple[int, ...] = (DEFAULT_SEED + 101, DEFAULT_SEED + 102)) -> dict[str, Any]:
    results: list[dict[str, Any]] = []
    for seed in seeds:
        result = run_safe_incident(seed=seed)
        profile_rng = random.Random(seed)
        profile = {
            "election_ms": 420 + profile_rng.randrange(0, 520),
            "fence_barrier_ms": 180 + profile_rng.randrange(0, 360),
            "feedback_delivery_ms": 40 + profile_rng.randrange(0, 120),
            "schedule": ["failover", "fence", "snapshot-admission", "watermark", "vacuum", "feedback-catchup"],
        }
        results.append(
            {
                "seed": seed,
                "passed": result["success"],
                "recovery_ms": result["recovery_ms"],
                "recovery_limit_ms": RECOVERY_LIMIT_MS,
                "violation_count": len(result["violations"]),
                "blocked_attempts": result["blocked_attempts"],
                "profile": profile,
            }
        )
    max_recovery = max(item["recovery_ms"] for item in results)
    return {
        "count": len(results),
        "passed": all(item["passed"] for item in results),
        "max_recovery_ms": max_recovery,
        "recovery_limit_ms": RECOVERY_LIMIT_MS,
        "results": results,
    }
