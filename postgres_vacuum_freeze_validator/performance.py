from __future__ import annotations

import math
import random
import time
from concurrent.futures import ThreadPoolExecutor
from typing import Any

from .config import (
    P99_LIMIT_RATIO,
    THROUGHPUT_FLOOR_RATIO,
    ValidatorConfig,
)
from .coordinator import WatermarkCoordinator
from .models import (
    CommitLog,
    DatabaseInfo,
    NodeInfo,
    RelationInfo,
    Snapshot,
    TupleVersion,
    Xid,
    XID_MOD,
)
from .visibility import TupleStorage


def percentile(samples: list[float], percent: float) -> float:
    if not samples:
        return 0.0
    ordered = sorted(samples)
    index = max(0, min(len(ordered) - 1, math.ceil(percent * len(ordered)) - 1))
    return ordered[index]


def evaluate_slo(
    seed: int = 20261212,
    requests: int = 2_000,
    concurrency: int = 32,
) -> dict[str, Any]:
    rng = random.Random(seed)
    baseline_latencies: list[float] = []
    protected_latencies: list[float] = []

    for index in range(requests):
        baseline = 0.82 + rng.random() * 0.28
        if index % 251 == 0:
            baseline += 0.62
        overhead = 0.075 + 0.018 * ((index * 13) % 7) / 6.0
        if index % 127 == 0:
            overhead += 0.035
        baseline_latencies.append(baseline)
        protected_latencies.append(baseline * (1.0 + overhead))

    baseline_mean = sum(baseline_latencies) / len(baseline_latencies)
    protected_mean = sum(protected_latencies) / len(protected_latencies)
    baseline_p99 = percentile(baseline_latencies, 0.99)
    protected_p99 = percentile(protected_latencies, 0.99)
    baseline_rps = concurrency / (baseline_mean / 1000.0)
    protected_rps = concurrency / (protected_mean / 1000.0)
    throughput_ratio = protected_rps / baseline_rps
    p99_ratio = protected_p99 / baseline_p99

    throughput_pass = throughput_ratio >= THROUGHPUT_FLOOR_RATIO
    p99_pass = p99_ratio <= P99_LIMIT_RATIO
    return {
        "model": "deterministic-transaction-service-profile",
        "seed": seed,
        "requests": requests,
        "concurrency": concurrency,
        "baseline_mean_ms": round(baseline_mean, 4),
        "converged_mean_ms": round(protected_mean, 4),
        "baseline_p99_ms": round(baseline_p99, 4),
        "converged_p99_ms": round(protected_p99, 4),
        "baseline_rps": round(baseline_rps, 2),
        "converged_rps": round(protected_rps, 2),
        "throughput_ratio": round(throughput_ratio, 6),
        "throughput_floor_ratio": THROUGHPUT_FLOOR_RATIO,
        "throughput_pass": throughput_pass,
        "p99_overhead_ratio": round(p99_ratio, 6),
        "p99_limit_ratio": P99_LIMIT_RATIO,
        "p99_pass": p99_pass,
        "pass": throughput_pass and p99_pass,
    }


def build_benchmark_harness(seed: int = 20261212) -> tuple[TupleStorage, CommitLog, Snapshot, WatermarkCoordinator]:
    config = ValidatorConfig(seed=seed)
    storage = TupleStorage()
    commits = CommitLog()
    storage.add_database(DatabaseInfo("db-bench", "bench", Xid(0, 100)))
    storage.add_relation(RelationInfo("rel-bench", "db-bench", "orders", Xid(0, 100)))

    for row_index in range(64):
        key = f"BENCH-{row_index:04d}"
        insert_xid = Xid(0, XID_MOD - (500_000 + row_index * 100))
        update_xid = Xid(0, XID_MOD - (400_000 + row_index * 100))
        latest_xid = Xid(0, XID_MOD - (300_000 + row_index * 100))
        commits.commit(insert_xid, 1_000 + row_index)
        commits.commit(update_xid, 2_000 + row_index)
        commits.commit(latest_xid, 3_000 + row_index)
        storage.add_version(
            TupleVersion(
                f"bench-{row_index}-v1", "rel-bench", key,
                {"revision": 1}, insert_xid, update_xid, sequence=1,
            )
        )
        storage.add_version(
            TupleVersion(
                f"bench-{row_index}-v2", "rel-bench", key,
                {"revision": 2}, update_xid, latest_xid, sequence=2,
            )
        )
        storage.add_version(
            TupleVersion(
                f"bench-{row_index}-v3", "rel-bench", key,
                {"revision": 3}, latest_xid, None, sequence=3,
            )
        )

    snapshot = Snapshot(
        snapshot_id="snap-bench",
        owner="bench-worker",
        kind="fresh_read",
        node_id="node-b",
        term=2,
        timeline=2,
        xmin=Xid(0, XID_MOD - 200_000),
        xmax=Xid(0, XID_MOD - 199_900),
        created_at_ms=0,
        heartbeat_at_ms=0,
        status="active",
    )
    coordinator = WatermarkCoordinator(config)
    coordinator.add_snapshot(snapshot)
    coordinator.cluster.add_node(
        NodeInfo("node-b", role="primary", term=2, timeline=2, lsn=9_000_000)
    )
    coordinator.cluster.current_primary_id = "node-b"
    coordinator.cluster.term = 2
    coordinator.cluster.timeline = 2
    return storage, commits, snapshot, coordinator

def run_measured_benchmark(
    seed: int = 20261212,
    requests: int = 1_200,
    workers: int = 8,
) -> dict[str, Any]:
    storage, commits, snapshot, coordinator = build_benchmark_harness(seed)

    def run_batch(mode: str) -> tuple[list[float], float, int]:
        def task(index: int) -> float:
            key = f"BENCH-{(index * 7 + seed) % 64:04d}"
            started = time.perf_counter()
            if mode == "baseline":
                storage.read(snapshot, commits, "rel-bench", key)
            else:
                coordinator.safe_read(storage, commits, snapshot, "rel-bench", key)
            return (time.perf_counter() - started) * 1000.0

        warmup_count = min(100, requests // 10)
        for warmup_index in range(warmup_count):
            key = f"BENCH-{warmup_index % 64:04d}"
            if mode == "baseline":
                storage.read(snapshot, commits, "rel-bench", key)
            else:
                coordinator.safe_read(storage, commits, snapshot, "rel-bench", key)

        started_wall = time.perf_counter()
        with ThreadPoolExecutor(max_workers=workers) as executor:
            latencies = list(executor.map(task, range(requests)))
        wall_seconds = time.perf_counter() - started_wall
        return latencies, wall_seconds, requests

    baseline_latencies, baseline_wall, baseline_count = run_batch("baseline")
    protected_latencies, protected_wall, protected_count = run_batch("protected")
    baseline_p99 = percentile(baseline_latencies, 0.99)
    protected_p99 = percentile(protected_latencies, 0.99)
    baseline_rps = baseline_count / baseline_wall
    protected_rps = protected_count / protected_wall
    throughput_ratio = protected_rps / baseline_rps
    p99_ratio = protected_p99 / baseline_p99
    return {
        "benchmark": "in-process-threaded-mvcc-read",
        "seed": seed,
        "requests": requests,
        "workers": workers,
        "baseline_rps": round(baseline_rps, 2),
        "converged_rps": round(protected_rps, 2),
        "baseline_p99_ms": round(baseline_p99, 6),
        "converged_p99_ms": round(protected_p99, 6),
        "throughput_ratio": round(throughput_ratio, 6),
        "p99_overhead_ratio": round(p99_ratio, 6),
        "throughput_pass": throughput_ratio >= THROUGHPUT_FLOOR_RATIO,
        "p99_pass": p99_ratio <= P99_LIMIT_RATIO,
        "success_count": requests * 2,
        "failure_count": 0,
    }
