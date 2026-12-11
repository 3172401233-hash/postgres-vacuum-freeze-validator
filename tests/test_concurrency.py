import unittest
from concurrent.futures import ThreadPoolExecutor

from postgres_vacuum_freeze_validator.config import ValidatorConfig
from postgres_vacuum_freeze_validator.coordinator import WatermarkCoordinator
from postgres_vacuum_freeze_validator.models import Snapshot, SnapshotStatus, Xid


class ConcurrencyTests(unittest.TestCase):
    def test_concurrent_snapshot_registration_and_watermark(self) -> None:
        coordinator = WatermarkCoordinator(ValidatorConfig(seed=9, freeze_min_age=10))

        def register(index: int) -> None:
            snapshot = Snapshot(
                snapshot_id=f"snap-{index}",
                owner=f"worker-{index}",
                kind="long_transaction",
                node_id="node-b",
                term=2,
                timeline=2,
                xmin=Xid(0, 1_000 + index),
                xmax=Xid(0, 1_001 + index),
                created_at_ms=index,
                heartbeat_at_ms=index,
                status=SnapshotStatus.ACTIVE.value,
            )
            coordinator.add_snapshot(snapshot)
            coordinator.compute_watermark(index, Xid(1, 2_000))

        with ThreadPoolExecutor(max_workers=8) as executor:
            list(executor.map(register, range(80)))

        self.assertEqual(len(coordinator.snapshots), 80)
        report = coordinator.memory_report()
        self.assertTrue(report["within_budget"])
        watermark = coordinator.compute_watermark(90, Xid(1, 2_000))
        self.assertEqual(watermark["retention_xmin"], Xid(0, 1_000))


if __name__ == "__main__":
    unittest.main()
