import unittest

from postgres_vacuum_freeze_validator.bounded import (
    BoundedDeadTupleQueue,
    BoundedRecordStore,
    MemoryBudget,
)
from postgres_vacuum_freeze_validator.config import ValidatorConfig
from postgres_vacuum_freeze_validator.coordinator import (
    SnapshotRegistry,
    WatermarkRegistry,
)
from postgres_vacuum_freeze_validator.models import (
    BudgetExceededError,
    DeadTupleCandidate,
    Snapshot,
    SnapshotStatus,
    WatermarkError,
    XID_MOD,
    Xid,
    XidClock,
)


def make_snapshot(snapshot_id: str, status: str = SnapshotStatus.ACTIVE.value, closed_at: int | None = None) -> Snapshot:
    return Snapshot(
        snapshot_id=snapshot_id,
        owner=f"owner-{snapshot_id}",
        kind="long_transaction",
        node_id="node-a",
        term=1,
        timeline=1,
        xmin=Xid(0, 100),
        xmax=Xid(0, 101),
        created_at_ms=0,
        heartbeat_at_ms=0,
        status=status,
        closed_at_ms=closed_at,
    )


class XidWrapTests(unittest.TestCase):
    def test_full_epoch_order_is_wrap_aware(self) -> None:
        old_pre_wrap = Xid(0, XID_MOD - 10)
        new_post_wrap = Xid(1, 1)
        self.assertLess(old_pre_wrap, new_post_wrap)
        self.assertEqual(
            min([new_post_wrap, old_pre_wrap], key=lambda item: item.full),
            old_pre_wrap,
        )
        self.assertGreater(new_post_wrap.raw, 0)
        self.assertLess(new_post_wrap.raw, old_pre_wrap.raw)

    def test_clock_crosses_uint32_boundary(self) -> None:
        clock = XidClock(0, XID_MOD - 2)
        first = clock.allocate()
        second = clock.allocate()
        third = clock.allocate()
        self.assertEqual(first, Xid(0, XID_MOD - 2))
        self.assertEqual(second, Xid(0, XID_MOD - 1))
        self.assertEqual(third.epoch, 1)
        self.assertEqual(third.value, 3)

    def test_retreat_and_advance_cross_epoch(self) -> None:
        post_wrap = Xid(1, 100)
        before = post_wrap.retreat(200)
        self.assertEqual(before.epoch, 0)
        self.assertEqual(before.value, XID_MOD - 100)
        self.assertEqual(before.advance(200), post_wrap)


class MemoryBudgetTests(unittest.TestCase):
    def test_entry_and_byte_limits_are_enforced(self) -> None:
        budget = MemoryBudget("unit", max_entries=2, max_bytes=10_000)
        budget.reserve(10, 1)
        budget.reserve(20, 1)
        with self.assertRaises(BudgetExceededError):
            budget.reserve(1, 1)

        byte_budget = MemoryBudget("bytes", max_entries=10, max_bytes=50)
        with self.assertRaises(BudgetExceededError):
            byte_budget.reserve(51, 1)

    def test_bounded_record_store_rejects_oversized_record(self) -> None:
        store = BoundedRecordStore("records", max_entries=10, max_bytes=128)
        with self.assertRaises(BudgetExceededError):
            store.put("big", {"payload": "x" * 1000})
        store.put("small", {"ok": True})
        self.assertEqual(len(store), 1)
        report = store.report()
        self.assertTrue(report["within_budget"])
        self.assertGreater(report["used_bytes"], 0)

    def test_dead_tuple_queue_replaces_and_caps(self) -> None:
        queue = BoundedDeadTupleQueue(max_entries=1, max_bytes=10_000)
        first = DeadTupleCandidate("c1", "t1", "r1", "k1", Xid(0, 1), None, "dead", 0)
        second = DeadTupleCandidate("c2", "t2", "r1", "k2", Xid(0, 2), None, "dead", 0)
        queue.upsert(first)
        queue.upsert(DeadTupleCandidate("c1", "t1", "r1", "k1", Xid(0, 1), None, "updated", 0))
        self.assertEqual(len(queue), 1)
        self.assertEqual(queue.get("c1").reason, "updated")
        with self.assertRaises(BudgetExceededError):
            queue.upsert(second)
        self.assertTrue(queue.discard("c1"))
        self.assertEqual(len(queue), 0)

    def test_snapshot_registry_evicts_closed_records_before_rejecting(self) -> None:
        config = ValidatorConfig(snapshot_max_entries=2, snapshot_max_bytes=10_000_000)
        registry = SnapshotRegistry(
            "snapshots",
            config.snapshot_max_entries,
            config.snapshot_max_bytes,
        )
        registry.add(make_snapshot("old-closed", SnapshotStatus.CLOSED.value, closed_at=10))
        registry.add(make_snapshot("active-1"))
        registry.add(make_snapshot("active-2"))
        self.assertNotIn("old-closed", registry)
        self.assertIn("active-1", registry)
        self.assertIn("active-2", registry)
        self.assertEqual(len(registry), 2)

    def test_watermark_registry_rejects_regression_and_unsafe_advance(self) -> None:
        registry = WatermarkRegistry("watermarks", 10, 10_000)
        registry.advance("db", Xid(0, 100), 0, "init")
        with self.assertRaises(WatermarkError):
            registry.advance("db", Xid(0, 99), 1, "regress")
        registry.advance("db", Xid(0, 200), 2, "safe", allowed=Xid(0, 300))
        with self.assertRaises(WatermarkError):
            registry.advance("db", Xid(0, 400), 3, "unsafe", allowed=Xid(0, 300))
        record = registry.get("db")
        self.assertEqual(record.frozen_xid, Xid(0, 200))
        self.assertGreaterEqual(len(record.history), 2)


if __name__ == "__main__":
    unittest.main()
