from __future__ import annotations

from dataclasses import dataclass

DEFAULT_SEED = 20261212

RECOVERY_LIMIT_MS = 5_000
THROUGHPUT_FLOOR_RATIO = 0.75
P99_LIMIT_RATIO = 1.20


@dataclass(frozen=True, slots=True)
class ValidatorConfig:
    seed: int = DEFAULT_SEED
    freeze_min_age: int = 20_000
    freeze_max_age: int = 260_000
    feedback_heartbeat_timeout_ms: int = 10_000
    snapshot_max_entries: int = 4_096
    snapshot_max_bytes: int = 16 * 1024 * 1024
    watermark_max_entries: int = 1_024
    watermark_max_bytes: int = 4 * 1024 * 1024
    queue_max_entries: int = 4_096
    queue_max_bytes: int = 8 * 1024 * 1024
    feedback_max_entries: int = 256
    feedback_max_bytes: int = 1024 * 1024
    history_limit: int = 16
    recovery_limit_ms: int = RECOVERY_LIMIT_MS
    throughput_floor_ratio: float = THROUGHPUT_FLOOR_RATIO
    p99_limit_ratio: float = P99_LIMIT_RATIO
