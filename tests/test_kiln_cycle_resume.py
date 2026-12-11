"""Integration tests for crash-safe kiln-cycle resume, canonical receipts, and audit."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from zisha_kiln_align.car_grouping_policy import MIXED_CARS, SEPARATE_CARS
from zisha_kiln_align.firing_parity_probe import FiringParityProbeService
from zisha_kiln_align.http_api import KilnHttpApp
from zisha_kiln_align.kiln_ckpt_ledger import CycleNotFoundError, IdempotencyPayloadConflictError
from zisha_kiln_align.kiln_car_intake import KilnSampleRaw
from zisha_kiln_align.pipeline import ZishaKilnPipeline


def _noise_rows(cutoff: int) -> list[KilnSampleRaw]:
    return [
        KilnSampleRaw(
            "car-empty", 0, "empty-slot-1", cutoff - 10,
            15.0, 0.09, 1180.0, 8.0, 9.5, True,
        ),
        KilnSampleRaw(
            "car-future", 2, "expired-reading-1", cutoff + 120,
            16.0, 0.10, 1185.0, 9.0, 10.2, False,
        ),
    ]


class TestKilnCycleResumeParity(unittest.TestCase):
    """Split delivery + power restart + out-of-order chunks must equal the whole kiln."""

    def setUp(self) -> None:
        self.probe = FiringParityProbeService()
        self.cutoff = 1700010000
        self.samples = self.probe.generate_synthetic_kiln_samples(num_items=48, seed=2026)
        self.chunks = [tuple(self.samples[i::4]) for i in range(4)]

    def _reference_whole_kiln(self) -> tuple[ZishaKilnPipeline, object]:
        ref = ZishaKilnPipeline(db_path=":memory:")
        result = ref.submit_firing_cycle(
            batch_key="whole-kiln-reference",
            raw_samples=self.samples,
            cycle_cutoff_ts=self.cutoff,
            expected_generation=0,
            micro_batch_size=8,
        )
        return ref, result

    def test_restart_and_out_of_order_chunks_book_weights_equal_to_whole_kiln(self) -> None:
        ref, ref_result = self._reference_whole_kiln()
        try:
            with tempfile.TemporaryDirectory() as tmpdir:
                db_path = Path(tmpdir) / "kiln-resume.sqlite3"
                cycle_key = "yao-ci-resume-001"

                # First delivery phase: chunks 0 and 1; chunk 1 carries empty
                # saggars and an expired reading interleaved.
                p1 = ZishaKilnPipeline(db_path=db_path)
                try:
                    ack0 = p1.submit_firing_cycle(
                        batch_key="chunk-0", raw_samples=list(self.chunks[0]),
                        cycle_cutoff_ts=self.cutoff, expected_generation=0,
                        cycle_key=cycle_key, grouping="auto",
                    )
                    self.assertEqual(ack0.receipt.status, "cycle_chunk_buffered")
                    self.assertEqual(ack0.cycle_sample_count, len(self.chunks[0]))

                    ack1 = p1.submit_firing_cycle(
                        batch_key="chunk-1",
                        raw_samples=list(self.chunks[1]) + _noise_rows(self.cutoff),
                        cycle_cutoff_ts=self.cutoff, expected_generation=0,
                        cycle_key=cycle_key, grouping="auto",
                    )
                    self.assertEqual(ack1.cycle_sample_count, len(self.chunks[0]) + len(self.chunks[1]))
                    self.assertGreaterEqual(ack1.masked_samples, 2)

                    # Same fragment re-delivered with MORE empty slots must be a
                    # canonical idempotent chunk acknowledgement.
                    retry = p1.submit_firing_cycle(
                        batch_key="chunk-1-retry",
                        raw_samples=list(self.chunks[1]) + [_noise_rows(self.cutoff)[0]],
                        cycle_cutoff_ts=self.cutoff, expected_generation=0,
                        cycle_key=cycle_key, grouping="auto",
                    )
                    self.assertFalse(retry.is_new_chunk)
                    self.assertEqual(
                        retry.cycle_sample_count, len(self.chunks[0]) + len(self.chunks[1])
                    )
                finally:
                    p1.close()

                # Power outage: a brand-new pipeline reopens the WAL file and
                # resumes from persisted cycle state.
                p2 = ZishaKilnPipeline(db_path=db_path)
                try:
                    restored = p2.get_cycle_state(cycle_key)
                    self.assertEqual(restored["cycle"]["status"], "open")
                    self.assertEqual(
                        restored["cycle"]["sample_count"],
                        len(self.chunks[0]) + len(self.chunks[1]),
                    )
                    self.assertEqual(len(restored["chunks"]), 2)

                    # Remaining fragments arrive in reverse (out-of-order) order.
                    p2.submit_firing_cycle(
                        batch_key="chunk-3",
                        raw_samples=list(self.chunks[3]) + [_noise_rows(self.cutoff)[1]],
                        cycle_cutoff_ts=self.cutoff, expected_generation=0,
                        cycle_key=cycle_key, grouping="auto",
                    )
                    p2.submit_firing_cycle(
                        batch_key="chunk-2", raw_samples=list(self.chunks[2]),
                        cycle_cutoff_ts=self.cutoff, expected_generation=0,
                        cycle_key=cycle_key, grouping="auto",
                    )

                    final = p2.finalize_cycle(
                        cycle_key,
                        grouping="auto",
                        schedule_context={"schedule_urgency": "0.95"},
                    )
                    self.assertEqual(final.receipt.status, "committed")
                    self.assertEqual(final.receipt.generation, ref_result.receipt.generation)
                    self.assertEqual(final.model_state.generation, 1)
                    self.assertEqual(tuple(final.model_state.weights), tuple(ref_result.model_state.weights))
                    self.assertEqual(final.model_state.bias, ref_result.model_state.bias)
                    self.assertEqual(final.digest_hash, ref_result.digest_hash)
                    self.assertEqual(final.mean_mse, ref_result.mean_mse)

                    # The mixed/separate decision and its reason are in the ledger.
                    self.assertIsNotNone(final.grouping_decision)
                    self.assertEqual(final.grouping_decision["chosen_mode"], MIXED_CARS)
                    self.assertEqual(final.grouping_decision["reason_code"], "mixed_schedule_pressure")
                    self.assertTrue(final.grouping_decision["rationale"])

                    state = p2.get_ledger_state()
                    decisions = state["car_grouping_decisions"]
                    self.assertGreaterEqual(len(decisions), 1)
                    self.assertEqual(decisions[-1]["cycle_key"], cycle_key)
                    self.assertTrue(decisions[-1]["rationale"])
                    self.assertEqual(state["cycles"][-1]["status"], "finalized")
                    self.assertEqual(state["active_generation"], 1)

                    # Re-finalizing is idempotent and keeps the same booked weights.
                    replay = p2.finalize_cycle(cycle_key, grouping="auto")
                    self.assertEqual(replay.receipt.status, "idempotent_replay")
                    self.assertEqual(replay.receipt.generation, 1)
                    self.assertEqual(tuple(replay.model_state.weights), tuple(final.model_state.weights))
                finally:
                    p2.close()
        finally:
            ref.close()

    def test_cycle_complete_flag_finalizes_inline_through_submit_interface(self) -> None:
        ref, ref_result = self._reference_whole_kiln()
        try:
            with tempfile.TemporaryDirectory() as tmpdir:
                db_path = Path(tmpdir) / "inline.sqlite3"
                p = ZishaKilnPipeline(db_path=db_path)
                try:
                    p.submit_firing_cycle(
                        batch_key="c0", raw_samples=list(self.chunks[0]) + list(self.chunks[1]),
                        cycle_cutoff_ts=self.cutoff, expected_generation=0,
                        cycle_key="inline-yao", cycle_complete=False, grouping="auto",
                    )
                    result = p.submit_firing_cycle(
                        batch_key="c1", raw_samples=list(self.chunks[2]) + list(self.chunks[3]),
                        cycle_cutoff_ts=self.cutoff, expected_generation=0,
                        cycle_key="inline-yao", cycle_complete=True, grouping="auto",
                    )
                    self.assertEqual(result.receipt.status, "committed")
                    self.assertEqual(result.cycle_status, "finalized")
                    self.assertEqual(result.digest_hash, ref_result.digest_hash)
                    self.assertEqual(tuple(result.model_state.weights), tuple(ref_result.model_state.weights))
                finally:
                    p.close()
        finally:
            ref.close()

    def test_high_crosstalk_cycle_picks_separate_cars_and_records_reason(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            db_path = Path(tmpdir) / "separate.sqlite3"
            p = ZishaKilnPipeline(db_path=db_path)
            try:
                # Build a cycle whose last car is a severe warp outlier.
                base = list(self.samples[:30])
                spike = KilnSampleRaw(
                    "car-99", 1, "spike-cycle", self.cutoff - 1,
                    15.0, 0.09, 1180.0, 8.5, 22.5, False,
                )
                p.submit_firing_cycle(
                    batch_key="s0", raw_samples=base + [spike],
                    cycle_cutoff_ts=self.cutoff, expected_generation=0,
                    cycle_key="separate-yao", grouping="auto",
                    schedule_context={"schedule_pressure": "0.1"},
                )
                result = p.finalize_cycle("separate-yao", grouping="auto")
                self.assertEqual(result.grouping_decision["chosen_mode"], SEPARATE_CARS)
                self.assertIn(
                    result.grouping_decision["reason_code"],
                    ("separate_quarantine_isolation", "separate_crosstalk_risk"),
                )
                detail = p.get_cycle_state("separate-yao")
                self.assertTrue(detail["grouping_decisions"][-1]["rationale"])
            finally:
                p.close()

    def test_finalize_unknown_cycle_raises_not_found(self) -> None:
        p = ZishaKilnPipeline(db_path=":memory:")
        try:
            with self.assertRaises(CycleNotFoundError):
                p.finalize_cycle("does-not-exist")
        finally:
            p.close()


class TestCanonicalReceiptInvariance(unittest.TestCase):
    """Empty slots and expired readings must not change receipts or training."""

    def setUp(self) -> None:
        self.probe = FiringParityProbeService()
        self.cutoff = 1700010000
        self.samples = self.probe.generate_synthetic_kiln_samples(num_items=24, seed=77)

    def test_padding_and_expired_supplement_replays_original_receipt(self) -> None:
        p = ZishaKilnPipeline(db_path=":memory:")
        try:
            first = p.submit_firing_cycle(
                batch_key="legacy-yao", raw_samples=self.samples,
                cycle_cutoff_ts=self.cutoff, expected_generation=0,
                micro_batch_size=4,
            )
            self.assertEqual(first.receipt.status, "committed")

            supplemented = p.submit_firing_cycle(
                batch_key="legacy-yao",
                raw_samples=list(self.samples) + _noise_rows(self.cutoff),
                cycle_cutoff_ts=self.cutoff, expected_generation=0,
                micro_batch_size=4,
            )
            self.assertEqual(supplemented.receipt.status, "idempotent_replay")
            self.assertEqual(supplemented.receipt.payload_hash, first.receipt.payload_hash)
            self.assertEqual(supplemented.receipt.generation, first.receipt.generation)
            self.assertEqual(
                tuple(supplemented.model_state.weights), tuple(first.model_state.weights)
            )
            self.assertEqual(supplemented.digest_hash, first.digest_hash)
        finally:
            p.close()

    def test_genuinely_different_content_still_conflicts(self) -> None:
        p = ZishaKilnPipeline(db_path=":memory:")
        try:
            p.submit_firing_cycle(
                batch_key="conflict-yao", raw_samples=self.samples[:12],
                cycle_cutoff_ts=self.cutoff, expected_generation=0,
            )
            with self.assertRaises(IdempotencyPayloadConflictError):
                p.submit_firing_cycle(
                    batch_key="conflict-yao", raw_samples=self.samples[12:24],
                    cycle_cutoff_ts=self.cutoff, expected_generation=0,
                )
            # Ledger head untouched by the rejected conflicting submission.
            self.assertEqual(p.get_ledger_state()["active_generation"], 1)
        finally:
            p.close()


class TestCycleHttpProtocol(unittest.TestCase):
    """Exercise the new cycle/grouping HTTP routes through the dispatch router."""

    def test_cycle_routes_finalize_and_audit_over_http_dispatch(self) -> None:
        probe = FiringParityProbeService()
        samples = probe.generate_synthetic_kiln_samples(num_items=20, seed=909)
        rows = [
            {
                "kiln_car_id": s.kiln_car_id, "saggar_pos": s.saggar_pos,
                "sample_id": s.sample_id, "event_ts": s.event_ts,
                "clay_moisture_pct": s.clay_moisture_pct,
                "iron_oxide_ratio": s.iron_oxide_ratio,
                "peak_temp_c": s.peak_temp_c, "soak_hours": s.soak_hours,
                "linear_shrinkage_pct": s.linear_shrinkage_pct,
                "is_padding": s.is_padding,
            }
            for s in samples
        ]
        p = ZishaKilnPipeline(db_path=":memory:")
        app = KilnHttpApp(p)
        try:
            status, body = app.dispatch(
                "POST", "/api/v1/kiln-batches",
                {
                    "batch_key": "http-c0", "cycle_id": "http-cycle",
                    "expected_generation": 0, "cycle_cutoff_ts": 1700010000,
                    "grouping": "auto", "samples": rows[:10],
                },
            )
            self.assertEqual(status, 200)
            self.assertEqual(body["status"], "cycle_chunk_buffered")

            status, body = app.dispatch(
                "POST", "/api/v1/kiln-batches",
                {
                    "batch_key": "http-c1", "kiln_cycle_id": "http-cycle",
                    "expected_generation": 0, "cycle_cutoff_ts": 1700010000,
                    "car_grouping": "auto", "samples": rows[10:],
                },
            )
            self.assertEqual(status, 200)
            self.assertEqual(body["cycle_sample_count"], 20)

            status, body = app.dispatch(
                "POST", "/api/v1/kiln-cycles/finalize",
                {"cycle_key": "http-cycle", "grouping": "auto", "schedule_urgency": "0.9"},
            )
            self.assertEqual(status, 200)
            self.assertEqual(body["status"], "committed")
            self.assertTrue(body["grouping_decision"]["rationale"])

            status, body = app.dispatch("GET", "/api/v1/car-grouping/decisions")
            self.assertEqual(status, 200)
            self.assertGreaterEqual(len(body["decisions"]), 1)

            status, body = app.dispatch(
                "POST", "/api/v1/kiln-cycles/detail", {"cycle_key": "http-cycle"}
            )
            self.assertEqual(status, 200)
            self.assertEqual(body["cycle"]["status"], "finalized")

            status, _ = app.dispatch(
                "POST", "/api/v1/kiln-cycles/detail", {"cycle_key": "missing"}
            )
            self.assertEqual(status, 404)

            status, body = app.dispatch(
                "POST", "/api/v1/car-grouping/decide",
                {
                    "cycle_key": "http-policy", "grouping": "auto",
                    "schedule_pressure": "0.1",
                    "car_mean_residuals": {"c1": "0.1", "c2": "3.0", "c3": "3.2"},
                    "quarantined_cars": ["c2"],
                },
            )
            self.assertEqual(status, 200)
            self.assertEqual(body["chosen_mode"], SEPARATE_CARS)
        finally:
            p.close()


if __name__ == "__main__":
    unittest.main()
