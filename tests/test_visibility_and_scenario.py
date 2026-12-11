import unittest

from postgres_vacuum_freeze_validator.config import ValidatorConfig
from postgres_vacuum_freeze_validator.coordinator import WatermarkCoordinator
from postgres_vacuum_freeze_validator.models import Xid
from postgres_vacuum_freeze_validator.scenario import (
    MAIN_KEY,
    MAIN_RELATION_ID,
    build_world,
    run_matrix,
    run_naive_incident,
    run_safe_incident,
)
from postgres_vacuum_freeze_validator.visibility import tuple_version_visible


class MvccScenarioTests(unittest.TestCase):
    def test_three_old_snapshots_see_three_distinct_versions(self) -> None:
        world = build_world(seed=7)
        long_snapshot = world.coordinator.snapshots.get("snap-long-txn")
        disc_snapshot = world.coordinator.snapshots.get("snap-disconnected-session")
        lag_snapshot = world.coordinator.snapshots.get("snap-lag-replica")

        long_view = world.storage.read(long_snapshot, world.commits, MAIN_RELATION_ID, MAIN_KEY)
        disc_view = world.storage.read(disc_snapshot, world.commits, MAIN_RELATION_ID, MAIN_KEY)
        lag_view = world.storage.read(lag_snapshot, world.commits, MAIN_RELATION_ID, MAIN_KEY)

        self.assertEqual(long_view.value["revision"], 2)
        self.assertEqual(disc_view.value["revision"], 3)
        self.assertEqual(lag_view.value["revision"], 4)
        self.assertFalse(tuple_version_visible(world.storage.get_version("tuple-9001-v2"), lag_snapshot, world.commits))
        self.assertTrue(tuple_version_visible(world.storage.get_version("tuple-9001-v2"), long_snapshot, world.commits))

    def test_naive_policy_reproduces_all_critical_faults(self) -> None:
        result = run_naive_incident(seed=20261212)
        self.assertFalse(result["passed_validator"])
        self.assertTrue(result["reproduces_incident"])
        codes = set(result["codes"])
        for code in [
            "STALE_SNAPSHOT_APPLIED_TO_NEW_PRIMARY",
            "STALE_PRIMARY_WRITE_ACCEPTED",
            "EARLIEST_VISIBLE_XID_DISAGREEMENT",
            "OLD_SNAPSHOT_VERSION_REMOVED",
            "LAGGING_REPLICA_LOST_VERSION",
            "DELAYED_FEEDBACK_WATERMARK_IGNORED",
            "REPLICATION_FORK_RISK",
        ]:
            self.assertIn(code, codes)
        self.assertGreaterEqual(len(result["read_failures"]), 4)

    def test_safe_incident_preserves_snapshots_and_converges(self) -> None:
        result = run_safe_incident(seed=20261212)
        self.assertEqual(result["violations"], [], result["violations"])
        self.assertTrue(result["success"])
        self.assertLessEqual(result["recovery_ms"], 5_000)
        self.assertEqual(result["accepted_divergent_writes"], [])

        phase_one = {item["snapshot_id"]: item for item in result["reads_phase_one"]}
        self.assertEqual(phase_one["snap-long-txn"]["revision"], 2)
        self.assertEqual(phase_one["snap-disconnected-session"]["revision"], 3)
        self.assertEqual(phase_one["snap-lag-replica"]["revision"], 4)
        self.assertEqual(phase_one["snap-fresh-after-failover"]["revision"], 6)
        self.assertEqual(result["replica_lag_read"]["revision"], 4)

        preserved = {item["version_id"] for item in result["vacuum_phase_one"]["preserved_versions"]}
        self.assertIn("tuple-9001-v2", preserved)
        self.assertIn("tuple-9001-v3", preserved)
        self.assertIn("tuple-9001-v4", preserved)
        reclaimed_phase_one = set(result["vacuum_phase_one"]["reclaimed_version_ids"])
        self.assertNotIn("tuple-9001-v2", reclaimed_phase_one)
        self.assertNotIn("tuple-9001-v3", reclaimed_phase_one)
        self.assertNotIn("tuple-9001-v4", reclaimed_phase_one)
        self.assertIn("tuple-9001-v1", reclaimed_phase_one)

        wm = result["watermark_converged"]
        self.assertEqual(wm["retention_xmin"], wm["oldest_transaction_xmin"])
        self.assertEqual(wm["retention_xmin"], wm["oldest_feedback_xmin"])
        self.assertTrue(wm["write_available"])
        self.assertTrue(result["watermark_monotonic"])
        self.assertTrue(result["memory"]["within_budget"])
        self.assertTrue(result["unaffected"]["success"])
        self.assertEqual(result["reads_final"]["fresh"]["revision"], 6)
        self.assertEqual(result["reads_final"]["caught_replica"]["revision"], 6)

    def test_matrix_seeds_all_meet_recovery_deadline(self) -> None:
        matrix = run_matrix(seeds=(101, 102))
        self.assertTrue(matrix["passed"])
        self.assertLessEqual(matrix["max_recovery_ms"], 5_000)
        self.assertEqual(matrix["count"], 2)

    def test_coordinator_watermark_uses_epoch_aware_minimum(self) -> None:
        coordinator = WatermarkCoordinator(ValidatorConfig(seed=1))
        watermark = coordinator.compute_watermark(
            now_ms=100,
            current_xid=Xid(1, 1_000),
            database_id="missing",
        )
        self.assertEqual(watermark["retention_xmin"], Xid(1, 1_000))
        self.assertEqual(watermark["freeze_limit"], Xid(0, XID_MOD_MINUS(19_000)))


def XID_MOD_MINUS(offset: int) -> int:
    from postgres_vacuum_freeze_validator.models import XID_MOD

    return XID_MOD - offset


if __name__ == "__main__":
    unittest.main()
