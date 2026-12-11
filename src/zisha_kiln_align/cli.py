"""Command-line interface for demo, bench, fault-replay, and HTTP serving."""

from __future__ import annotations

import argparse
import json
import os
import sys
import tempfile
from pathlib import Path
from typing import Sequence

from .firing_parity_probe import FiringParityProbeService
from .http_api import KilnHttpApp, build_http_server
from .kiln_car_intake import KilnSampleRaw
from .pipeline import ZishaKilnPipeline


def build_parser() -> argparse.ArgumentParser:
    """Build argument parser with demo, bench, fault-replay, and serve subcommands."""
    parser = argparse.ArgumentParser(
        prog="zisha_kiln_align",
        description="Yixing Zisha kiln shrinkage micro-batch alignment and checkpoint CLI",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    demo_p = sub.add_parser(
        "demo",
        help="Run end-to-end firing cycle submission, idempotency, and rollback demo",
    )
    demo_p.add_argument(
        "--db",
        default=":memory:",
        help="SQLite ledger path (default: :memory:)",
    )
    demo_p.add_argument(
        "--items",
        type=int,
        default=24,
        help="Number of synthetic kiln car samples per cycle (default: 24)",
    )

    bench_p = sub.add_parser(
        "bench",
        help="Run O(N) memory and micro-batch throughput benchmark",
    )
    bench_p.add_argument(
        "--items",
        type=int,
        default=600,
        help="Total synthetic firing telemetry items (default: 600)",
    )
    bench_p.add_argument(
        "--batches",
        type=int,
        default=20,
        help="Number of micro-batch cycles (default: 20)",
    )

    fault_p = sub.add_parser(
        "fault-replay",
        help="Run six-mode numerical parity and fault-injection replay suite",
    )
    fault_p.add_argument(
        "--db",
        default=":memory:",
        help="SQLite ledger path for fault replay (default: :memory:)",
    )

    serve_p = sub.add_parser(
        "serve",
        help="Start ThreadingHTTPServer exposing alignment and ledger endpoints",
    )
    serve_p.add_argument("--host", default="0.0.0.0", help="Bind address (default: 0.0.0.0)")
    serve_p.add_argument("--port", type=int, default=8000, help="Bind port (default: 8000)")
    serve_p.add_argument(
        "--db",
        default=os.environ.get("ZISHA_DB_PATH", ":memory:"),
        help="SQLite ledger path (default: $ZISHA_DB_PATH or :memory:)",
    )

    resume_p = sub.add_parser(
        "resume-demo",
        help="Simulate power-loss restart, out-of-order chunks, padding supplements, and whole-kiln parity",
    )
    resume_p.add_argument(
        "--items",
        type=int,
        default=48,
        help="Number of synthetic kiln samples for the resumed cycle (default: 48)",
    )
    resume_p.add_argument(
        "--chunks",
        type=int,
        default=4,
        help="Number of delivery chunks to split the kiln into (default: 4)",
    )
    resume_p.add_argument(
        "--db",
        default=None,
        help="SQLite ledger path (default: a fresh temporary file so restart can be simulated)",
    )
    return parser


def run_demo_command(db_path: str = ":memory:", num_items: int = 24) -> dict[str, object]:
    """Execute multi-car firing cycles, idempotent replay, and rollback demonstration."""
    probe = FiringParityProbeService()
    samples_c1 = probe.generate_synthetic_kiln_samples(num_items=num_items, seed=11)
    samples_c2 = probe.generate_synthetic_kiln_samples(num_items=num_items, seed=22)
    pipeline = ZishaKilnPipeline(db_path=db_path)
    try:
        res1 = pipeline.submit_firing_cycle(
            batch_key="kiln-cycle-001",
            raw_samples=samples_c1,
            cycle_cutoff_ts=1700010000,
            expected_generation=0,
            micro_batch_size=4,
        )
        replay = pipeline.submit_firing_cycle(
            batch_key="kiln-cycle-001",
            raw_samples=samples_c1,
            cycle_cutoff_ts=1700010000,
            expected_generation=0,
            micro_batch_size=4,
        )
        res2 = pipeline.submit_firing_cycle(
            batch_key="kiln-cycle-002",
            raw_samples=samples_c2,
            cycle_cutoff_ts=1700020000,
            expected_generation=1,
            shard_by_car=True,
        )
        rollback = pipeline.rollback_version(target_generation=1, expected_generation=2)
        parity = pipeline.run_parity_audit(samples_c1, cycle_cutoff_ts=1700010000)
        final_state = pipeline.get_ledger_state()
        return {
            "cycle_1": res1.to_dict(),
            "cycle_1_replay_status": replay.receipt.status,
            "cycle_2_generation": res2.receipt.generation,
            "rollback": rollback,
            "parity_all_match": parity.all_match,
            "final_ledger_state": final_state,
        }
    finally:
        pipeline.close()


def run_bench_command(items: int = 600, batches: int = 20) -> dict[str, object]:
    """Execute tracemalloc and throughput benchmark and return JSON-serializable report."""
    probe = FiringParityProbeService()
    report = probe.run_benchmark(total_items=items, batches=batches)
    return report.to_dict()


def run_fault_replay_command(db_path: str = ":memory:") -> tuple[int, dict[str, object]]:
    """Run fault replay and return (exit_code, report_dict)."""
    probe = FiringParityProbeService()
    report = probe.run_fault_replay(db_path=db_path)
    return (0 if report.all_passed else 1), report.to_dict()


def run_resume_demo_command(
    num_items: int = 48,
    num_chunks: int = 4,
    db_path: str | None = None,
) -> tuple[int, dict[str, object]]:
    """Demonstrate crash-safe cycle resume and whole-kiln weight parity.

    The cycle is split into chunks; the first half is buffered by pipeline A
    (including padding/expired noise and a duplicate re-delivery), then A is
    closed to simulate a power outage. Pipeline B reopens the same WAL file,
    receives the remaining chunks out of order, and finalizes one whole-kiln
    generation. Its booked weights/digest are compared against a one-shot
    reference run over the identical valid samples.
    """
    probe = FiringParityProbeService()
    cutoff = 1700010000
    cycle_key = "resume-demo-yao-ci"
    samples = probe.generate_synthetic_kiln_samples(num_items=max(num_items, num_chunks * 2), seed=20261211)
    num_chunks = max(2, min(num_chunks, len(samples)))
    # Interleave samples across chunks so each chunk touches several cars.
    chunks = [tuple(samples[i::num_chunks]) for i in range(num_chunks)]

    owns_temp_db = db_path is None
    if db_path is None:
        tmp = tempfile.NamedTemporaryFile(prefix="zisha_resume_", suffix=".sqlite3", delete=False)
        tmp.close()
        db_path = tmp.name

    checks: dict[str, object] = {}
    audit_rows: list[dict[str, object]] = []
    try:
        # Reference: one-shot whole kiln through the unchanged direct interface.
        ref = ZishaKilnPipeline(db_path=":memory:")
        try:
            ref_res = ref.submit_firing_cycle(
                batch_key="resume-demo-whole-reference",
                raw_samples=samples,
                cycle_cutoff_ts=cutoff,
                expected_generation=0,
                micro_batch_size=8,
            )
            reference = {
                "generation": ref_res.receipt.generation,
                "weights": [str(w) for w in ref_res.model_state.weights],
                "bias": str(ref_res.model_state.bias),
                "digest_hash": ref_res.digest_hash,
                "mean_mse": ref_res.mean_mse,
            }
        finally:
            ref.close()

        padding_noise = [
            KilnSampleRaw("car-empty", 0, "empty-slot-1", cutoff - 10, 15.0, 0.09, 1180.0, 8.0, 9.5, True),
            KilnSampleRaw("car-future", 2, "expired-reading-1", cutoff + 300, 16.0, 0.10, 1185.0, 9.0, 10.2),
        ]

        # Phase 1: before the simulated outage.
        half = max(1, num_chunks // 2)
        phase1_count = sum(len(chunks[i]) for i in range(half))
        p1 = ZishaKilnPipeline(db_path=db_path)
        try:
            for idx in range(half):
                chunk_samples = list(chunks[idx])
                if idx == 0:
                    chunk_samples = chunk_samples + padding_noise
                p1.submit_firing_cycle(
                    batch_key=f"resume-chunk-{idx}",
                    raw_samples=chunk_samples,
                    cycle_cutoff_ts=cutoff,
                    expected_generation=0,
                    cycle_key=cycle_key,
                    grouping="auto",
                )
            # Duplicate re-delivery of chunk 0 carrying extra empty saggars:
            # canonical fingerprint is unchanged -> idempotent chunk ack.
            retry = p1.submit_firing_cycle(
                batch_key="resume-chunk-0-retry",
                raw_samples=list(chunks[0]) + [padding_noise[0]],
                cycle_cutoff_ts=cutoff,
                expected_generation=0,
                cycle_key=cycle_key,
                grouping="auto",
            )
            checks["duplicate_chunk_idempotent"] = (
                getattr(retry, "is_new_chunk", True) is False
            )
        finally:
            p1.close()

        checks["persisted_across_restart"] = Path(db_path).exists()
        # Phase 2: restarted process, out-of-order remaining chunks + finalize.
        p2 = ZishaKilnPipeline(db_path=db_path)
        try:
            restored = p2.get_cycle_state(cycle_key)
            checks["restored_phase1_sample_count"] = (
                restored["cycle"]["sample_count"] == phase1_count
            )
            for idx in range(num_chunks - 1, half - 1, -1):  # reverse arrival order
                p2.submit_firing_cycle(
                    batch_key=f"resume-chunk-{idx}",
                    raw_samples=list(chunks[idx]),
                    cycle_cutoff_ts=cutoff,
                    expected_generation=0,
                    cycle_key=cycle_key,
                    grouping="auto",
                )
            final = p2.finalize_cycle(
                cycle_key=cycle_key,
                grouping="auto",
                schedule_context={
                    "schedule_urgency": "0.92",
                    "estimated_remaining_samples": 0,
                },
            )
            final_dict = final.to_dict()
            booked = {
                "generation": final.receipt.generation,
                "weights": [str(w) for w in final.model_state.weights],
                "bias": str(final.model_state.bias),
                "digest_hash": final.digest_hash,
                "mean_mse": final.mean_mse,
            }
            checks["weights_match_whole_kiln"] = booked["weights"] == reference["weights"]
            checks["bias_matches_whole_kiln"] = booked["bias"] == reference["bias"]
            checks["digest_matches_whole_kiln"] = booked["digest_hash"] == reference["digest_hash"]
            checks["mse_matches_whole_kiln"] = booked["mean_mse"] == reference["mean_mse"]
            checks["final_receipt_committed"] = final.receipt.status == "committed"
            checks["grouping_decision_audited"] = bool(final.grouping_decision and final.grouping_decision.get("rationale"))

            replay = p2.finalize_cycle(cycle_key=cycle_key, grouping="auto")
            checks["refinalize_idempotent"] = replay.receipt.status == "idempotent_replay"
            checks["refinalize_same_generation"] = replay.receipt.generation == final.receipt.generation

            state = p2.get_ledger_state()
            audit_rows = state["car_grouping_decisions"]
            checks["ledger_has_grouping_reason"] = len(audit_rows) >= 1 and all(
                row.get("reason_code") and row.get("rationale") for row in audit_rows
            )
            checks["no_padding_changed_count"] = (
                p2.get_cycle_state(cycle_key)["cycle"]["sample_count"] == len(samples)
            )
            report = {
                "event": "resume_demo_complete",
                "db_path": db_path,
                "cycle_key": cycle_key,
                "chunk_count": num_chunks,
                "total_samples": len(samples),
                "reference_whole_kiln": reference,
                "booked_after_restart": booked,
                "grouping_decision": final.grouping_decision,
                "grouping_audit_trail": audit_rows,
                "checks": checks,
                "all_passed": all(bool(v) for v in checks.values()),
            }
            return (0 if report["all_passed"] else 1), report
        finally:
            p2.close()
    finally:
        if owns_temp_db:
            try:
                Path(db_path).unlink(missing_ok=True)
                for suffix in ("-wal", "-shm"):
                    Path(str(db_path) + suffix).unlink(missing_ok=True)
            except OSError:
                pass


def main(argv: Sequence[str] | None = None) -> int:
    """CLI entrypoint dispatching demo, bench, fault-replay, and serve commands."""
    parser = build_parser()
    args = parser.parse_args(list(argv) if argv is not None else None)

    if args.command == "demo":
        output = run_demo_command(db_path=args.db, num_items=args.items)
        print(json.dumps(output, indent=2, sort_keys=True))
        return 0

    if args.command == "bench":
        output = run_bench_command(items=args.items, batches=args.batches)
        print(json.dumps(output, indent=2, sort_keys=True))
        return 0

    if args.command == "fault-replay":
        code, output = run_fault_replay_command(db_path=args.db)
        print(json.dumps(output, indent=2, sort_keys=True))
        return code

    if args.command == "resume-demo":
        code, output = run_resume_demo_command(
            num_items=args.items,
            num_chunks=args.chunks,
            db_path=args.db,
        )
        print(json.dumps(output, indent=2, sort_keys=True))
        return code

    if args.command == "serve":
        pipeline = ZishaKilnPipeline(db_path=args.db)
        app = KilnHttpApp(pipeline)
        server = build_http_server(app, host=args.host, port=args.port)
        print(
            json.dumps(
                {
                    "event": "server_started",
                    "host": args.host,
                    "port": args.port,
                    "routes": app.registered_routes,
                },
                sort_keys=True,
            ),
            flush=True,
        )
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass
        finally:
            server.server_close()
            pipeline.close()
        return 0

    print(json.dumps({"error": "unknown_command", "command": args.command}), file=sys.stderr)
    return 2
