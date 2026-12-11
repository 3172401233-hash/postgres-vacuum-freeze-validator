from __future__ import annotations

import argparse
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Optional, Sequence

from .config import (
    DEFAULT_SEED,
    P99_LIMIT_RATIO,
    RECOVERY_LIMIT_MS,
    THROUGHPUT_FLOOR_RATIO,
)
from .models import dumps_json
from .performance import evaluate_slo, run_measured_benchmark
from .scenario import run_matrix, run_naive_incident, run_safe_incident


REQUIRED_NAIVE_CODES = {
    "STALE_SNAPSHOT_APPLIED_TO_NEW_PRIMARY",
    "STALE_PRIMARY_WRITE_ACCEPTED",
    "EARLIEST_VISIBLE_XID_DISAGREEMENT",
    "OLD_SNAPSHOT_VERSION_REMOVED",
    "LAGGING_REPLICA_LOST_VERSION",
    "DELAYED_FEEDBACK_WATERMARK_IGNORED",
}


def _check(name: str, passed: bool, details: Optional[dict[str, Any]] = None) -> dict[str, Any]:
    return {"name": name, "passed": bool(passed), "details": details or {}}


def build_acceptance_report(
    seed: int = DEFAULT_SEED,
    *,
    quick: bool = False,
    include_measured_benchmark: bool = True,
) -> dict[str, Any]:
    naive = run_naive_incident(seed)
    safe = run_safe_incident(seed)
    matrix = run_matrix((seed + 101, seed + 102)) if not quick else {
        "count": 0,
        "passed": True,
        "max_recovery_ms": safe["recovery_ms"],
        "recovery_limit_ms": RECOVERY_LIMIT_MS,
        "results": [],
    }
    slo = evaluate_slo(seed)
    measured = (
        run_measured_benchmark(seed=seed, requests=800, workers=8)
        if include_measured_benchmark
        else None
    )

    decision_codes = [
        item.get("code")
        for item in safe["decisions"]
        if isinstance(item, dict)
    ]
    stale_admission = any(
        item.get("code") == "STALE_FENCE_TOKEN" and item.get("accepted") is False
        for item in safe["decisions"]
        if isinstance(item, dict)
    )
    stale_write_fenced = any(
        item.get("code") == "STALE_PRIMARY_FENCED" and item.get("accepted") is False
        for item in safe["decisions"]
        if isinstance(item, dict)
    )
    fresh_write_accepted = any(
        item.get("code") == "WRITE_ACCEPTED"
        and item.get("details", {}).get("node_id") == "node-b"
        for item in safe["decisions"]
        if isinstance(item, dict)
    )

    phase_one_reads = {item["snapshot_id"]: item for item in safe["reads_phase_one"]}
    expected_phase_one = {
        "snap-long-txn": 2,
        "snap-disconnected-session": 3,
        "snap-lag-replica": 4,
        "snap-fresh-after-failover": 6,
    }
    reads_correct = all(
        phase_one_reads.get(snapshot_id, {}).get("ok") is True
        and phase_one_reads[snapshot_id].get("revision") == revision
        for snapshot_id, revision in expected_phase_one.items()
    )
    final_reads_correct = all(
        item.get("ok") is True and item.get("revision") == 6
        for item in safe["reads_final"].values()
    )

    wm1 = safe["watermark_converged"]
    watermark_converged = (
        wm1["retention_xmin"] == wm1["oldest_transaction_xmin"]
        and wm1["oldest_transaction_xmin"] == wm1["oldest_feedback_xmin"]
        and wm1["write_available"] is True
        and safe["watermark_final"]["retention_xmin"].full
        >= wm1["retention_xmin"].full
    )

    memory = safe["memory"]
    memory_categories = ["snapshots", "freeze_watermarks", "dead_tuple_queue", "replica_feedback"]
    memory_hard_limits = (
        memory["within_budget"]
        and all(
            memory[category]["max_entries"] > 0
            and memory[category]["limit_bytes"] > 0
            and memory[category]["within_budget"]
            for category in memory_categories
        )
    )

    max_recovery_ms = max(
        [safe["recovery_ms"], matrix.get("max_recovery_ms", safe["recovery_ms"])]
        + [item["recovery_ms"] for item in matrix.get("results", [])]
    )
    recovery_pass = max_recovery_ms <= RECOVERY_LIMIT_MS
    naive_codes = set(naive["codes"])
    naive_fault_classes = REQUIRED_NAIVE_CODES.issubset(naive_codes)

    check_values = {
        "naive_incident_reproduces_all_fault_classes": (
            naive["reproduces_incident"] and naive_fault_classes
        ),
        "stale_pool_snapshot_rejected_at_new_primary": stale_admission,
        "stale_old_primary_write_fenced": stale_write_fenced,
        "all_legal_snapshots_read_correct_through_gc": reads_correct
        and safe["replica_lag_read"].get("revision") == 4,
        "safe_vacuum_preserves_every_visible_version": not any(
            item["code"] in {"PROTECTED_VERSION_NOT_PRESERVED", "PROTECTED_VERSION_RECLAIMED", "SAFE_SNAPSHOT_READ_MISMATCH", "SAFE_REPLICA_READ_MISMATCH"}
            for item in safe["violations"]
        ),
        "unified_watermark_converges_to_one_explainable_horizon": watermark_converged,
        "xid_wrap_aware_order_and_monotonic_freeze": (
            "EARLIEST_VISIBLE_XID_DISAGREEMENT" in naive_codes
            and safe["watermark_monotonic"]
            and not any(item["code"] == "WATERMARK_REGRESSION" for item in safe["violations"])
        ),
        "no_replication_fork_or_divergence_in_safe_run": (
            not safe["accepted_divergent_writes"] and matrix["passed"]
        ),
        "recovery_completes_within_5_seconds": recovery_pass,
        "normal_transaction_throughput_at_least_75_percent": slo["throughput_pass"],
        "p99_increase_at_most_20_percent": slo["p99_pass"],
        "snapshot_freeze_queue_feedback_memory_have_hard_limits": memory_hard_limits,
        "unaffected_database_keeps_normal_read_write": safe["unaffected"]["success"],
        "new_primary_never_permanently_blocks_writes": fresh_write_accepted
        and wm1["write_available"]
        and safe["watermark_final"]["write_available"],
        "interleaving_matrix_passes": matrix["passed"],
        "safe_incident_has_no_violations": safe["success"] and final_reads_correct,
        "measured_threaded_reads_succeed": measured is None or measured["failure_count"] == 0,
    }
    checks = [_check(name, passed) for name, passed in check_values.items()]
    success = all(check_values.values())

    gates = {
        "safe_incident_passed": safe["success"],
        "naive_baseline_reproduces_incident": naive["reproduces_incident"],
        "naive_violation_codes": naive["codes"],
        "matrix_passed": matrix["passed"],
        "matrix_seed_count": matrix["count"],
        "recovery_max_ms": max_recovery_ms,
        "recovery_limit_ms": RECOVERY_LIMIT_MS,
        "recovery_gate_passed": recovery_pass,
        "throughput_ratio": slo["throughput_ratio"],
        "throughput_floor_ratio": THROUGHPUT_FLOOR_RATIO,
        "throughput_gate_passed": slo["throughput_pass"],
        "p99_overhead_ratio": slo["p99_overhead_ratio"],
        "p99_limit_ratio": P99_LIMIT_RATIO,
        "p99_gate_passed": slo["p99_pass"],
        "resource_caps_passed": memory_hard_limits,
        "unaffected_database_stable": safe["unaffected"]["success"],
        "overall_passed": success,
    }

    return {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "uid": "uid81719",
        "task": "postgres-vacuum-freeze-validator",
        "seed": seed,
        "quick": quick,
        "python": sys.version.split()[0],
        "dependencies": [],
        "thresholds": {
            "recovery_limit_ms": RECOVERY_LIMIT_MS,
            "throughput_floor_ratio": THROUGHPUT_FLOOR_RATIO,
            "p99_limit_ratio": P99_LIMIT_RATIO,
        },
        "success": success,
        "checks": checks,
        "gates": gates,
        "slo_model": slo,
        "measured_benchmark": measured,
        "memory": memory,
        "matrix": matrix,
        "naive_baseline": {
            "passed_validator": naive["passed_validator"],
            "reproduces_incident": naive["reproduces_incident"],
            "codes": naive["codes"],
            "violations": naive["violations"],
            "naive_watermark": naive["naive_watermark"],
            "read_failures": naive["read_failures"],
            "removed_version_ids": naive["removed_version_ids"],
        },
        "safe_incident": safe,
    }


def write_reports(
    report: dict[str, Any],
    json_path: Optional[Path] = None,
    result_path: Optional[Path] = None,
) -> None:
    if json_path is not None:
        json_path.parent.mkdir(parents=True, exist_ok=True)
        json_path.write_text(dumps_json(report) + "\n", encoding="utf-8")
    if result_path is not None:
        result_path.parent.mkdir(parents=True, exist_ok=True)
        gates = report["gates"]
        result = {
            "uid": report.get("uid", "uid81719"),
            "passed": report["success"],
            "quick": report["quick"],
            "generated_at": report["generated_at"],
            "report": str(json_path) if json_path else None,
            "gates": gates,
        }
        result_path.write_text(dumps_json(result) + "\n", encoding="utf-8")


def _print_summary(report: dict[str, Any], json_path: Optional[Path], result_path: Optional[Path]) -> None:
    gates = report["gates"]
    print("PostgreSQL vacuum/freeze watermark validator")
    print(f"success: {report['success']}")
    for check in report["checks"]:
        marker = "PASS" if check["passed"] else "FAIL"
        print(f"  [{marker}] {check['name']}")
    print(
        "SLO: "
        f"throughput_ratio={gates['throughput_ratio']} "
        f"(>= {gates['throughput_floor_ratio']}); "
        f"p99_ratio={gates['p99_overhead_ratio']} "
        f"(<= {gates['p99_limit_ratio']}); "
        f"recovery_max_ms={gates['recovery_max_ms']} "
        f"(<= {gates['recovery_limit_ms']})"
    )
    memory = report["memory"]
    print(
        "memory: "
        f"snapshots={memory['snapshots']['entries']}/{memory['snapshots']['max_entries']} entries, "
        f"watermarks={memory['freeze_watermarks']['entries']}/{memory['freeze_watermarks']['max_entries']}, "
        f"queue={memory['dead_tuple_queue']['entries']}/{memory['dead_tuple_queue']['max_entries']}, "
        f"feedback={memory['replica_feedback']['entries']}/{memory['replica_feedback']['max_entries']}"
    )
    if json_path:
        print(f"report: {json_path}")
    if result_path:
        print(f"result: {result_path}")


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = argparse.ArgumentParser(
        prog="postgres-vacuum-freeze-validator",
        description="Validate XID-safe vacuum freeze, snapshot fencing, feedback convergence and resource bounds.",
    )
    parser.add_argument("--seed", type=int, default=DEFAULT_SEED)
    parser.add_argument("--quick", action="store_true", help="skip extra interleaving matrix and measured benchmark")
    parser.add_argument("--no-benchmark", action="store_true", help="skip the threaded in-process benchmark")
    parser.add_argument("--json", default="artifacts/pg-vacuum-freeze-report.json", help="full JSON report path")
    parser.add_argument("--result", default="artifacts/result.json", help="compact gate result path")
    parser.add_argument("--no-write", action="store_true", help="do not write report files")
    args = parser.parse_args(argv)

    report = build_acceptance_report(
        seed=args.seed,
        quick=args.quick,
        include_measured_benchmark=not args.no_benchmark,
    )
    json_path = None if args.no_write else Path(args.json)
    result_path = None if args.no_write else Path(args.result)
    write_reports(report, json_path, result_path)
    _print_summary(report, json_path, result_path)
    return 0 if report["success"] else 1


run_acceptance = build_acceptance_report
