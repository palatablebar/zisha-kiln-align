"""End-to-end orchestration pipeline propagating version, commits, and rollbacks.

The pipeline supports two delivery modes through the *same* kiln-car submission
interface:

1. **Direct batch mode** (default): one ``submit_firing_cycle`` call screens,
   scales, folds, steps, gates, and commits one generation exactly as before.
   Its receipt fingerprint is computed over the *screened canonical content*,
   so padding slots and causal-expired readings never change the receipt.

2. **Kiln-cycle resume mode** (``cycle_key`` present): fragments of one 整窑 are
   persisted idempotently in the WAL ledger, survive process restarts, may
   arrive out of order, and are folded into exactly one whole-kiln generation at
   finalization. The mixed-car/separate-car trade-off is decided by
   :class:`CarGroupingPolicyService` and the verdict is persisted in the ledger
   audit trail.
"""

from __future__ import annotations

import json
import threading
import time
from dataclasses import dataclass
from decimal import Decimal
from pathlib import Path
from typing import Any, Sequence

from .car_grouping_policy import (
    AUTO_GROUPING,
    MIXED_CARS,
    SEPARATE_CARS,
    CarGroupingContext,
    CarGroupingDecision,
    CarGroupingPolicyConfig,
    CarGroupingPolicyService,
    normalize_grouping_mode,
)
from .clay_shrink_scale import ClayScaleConfig, ClayScaleSnapshot, ClayShrinkScaleService
from .firing_grad_step import FiringGradStepService, GradStepConfig, ShrinkageModelState
from .firing_parity_probe import FiringParityProbeService, ParityAuditReport
from .kiln_car_intake import (
    IntakeConfig,
    KilnCarIntakeService,
    KilnSampleRaw,
    MaskedSample,
    compute_canonical_payload_hash,
)
from .kiln_ckpt_ledger import (
    CommitReceipt,
    CycleNotFoundError,
    GroupingDecisionRecord,
    KilnCkptLedgerService,
    LedgerGenerationRecord,
    RollbackRecord,
)
from .kiln_cycle_resume import (
    CHUNK_BUFFERED_STATUS,
    CycleChunkResult,
    KilnCycleResumeService,
)
from .saggar_shard_fold import FoldConfig, FoldLeaf, RetractionDelta, SaggarShardFoldService
from .warp_drift_gate import DriftGatePolicy, WarpDriftGateService, WarpGateDecision


def load_default_config(config_path: Path | None = None) -> dict[str, Any]:
    """Load default JSON configuration from config/defaults.json or fallback values."""
    candidate = config_path or (Path(__file__).resolve().parents[2] / "config" / "defaults.json")
    if candidate.is_file():
        return json.loads(candidate.read_text(encoding="utf-8"))
    return {
        "rule_version": "kiln-rule-v1",
        "decimal_precision": 34,
        "quantize_scale": "0.000000000001",
        "initial_learning_rate": "0.04",
        "thermal_lr_decay": "0.05",
        "max_grad_norm": "1.5",
        "initial_weights": ["0.35", "-0.20", "0.45", "0.18"],
        "initial_bias": "9.60",
        "drift_gate": {
            "max_warp_threshold": "1.25",
            "outlier_z_threshold": "3.0",
            "quarantine_residual_limit": "2.40",
            "temperature": "1.0",
        },
        "car_grouping": {
            "rule_version": "kiln-rule-v1",
            "schedule_pressure_threshold": "0.70",
            "crosstalk_risk_threshold": "0.60",
            "crosstalk_spread_scale": "0.50",
            "schedule_baseline_pressure": "0.35",
            "quarantine_risk_floor": "0.60",
            "decimal_precision": 34,
            "quantize_scale": "0.000000000001",
        },
        "sensor_sentinel_value": "-9999.0",
    }


_SCHEDULE_KWARG_FIELDS = (
    "schedule_pressure", "schedule_urgency", "urgency",
    "schedule_deadline_ts", "deadline_ts", "now_ts",
    "estimated_remaining_samples", "remaining_samples",
    "estimated_throughput_per_sec", "throughput_per_sec",
    "car_mean_residuals", "car_residuals", "car_metrics",
    "quarantined_cars", "car_ids", "car_sample_counts",
)


def _first_nonempty_kwarg(kwargs: dict[str, Any], fields: tuple[str, ...]) -> Any:
    for field in fields:
        value = kwargs.get(field)
        if value is not None and str(value).strip() != "":
            return value
    return None


def _truthy_kwarg(kwargs: dict[str, Any], fields: tuple[str, ...]) -> bool:
    for field in fields:
        value = kwargs.get(field)
        if isinstance(value, str):
            if value.strip().lower() in ("1", "true", "yes", "y", "final", "complete"):
                return True
        elif bool(value):
            return True
    return False


def _schedule_context_from_kwargs(kwargs: dict[str, Any]) -> dict[str, Any] | None:
    context: dict[str, Any] = {}
    nested = kwargs.get("schedule_context") or kwargs.get("schedule")
    if isinstance(nested, dict):
        context.update(nested)
    for field in _SCHEDULE_KWARG_FIELDS:
        if field in kwargs and kwargs[field] is not None:
            context[field] = kwargs[field]
    return context or None


@dataclass(frozen=True)
class CycleExecutionResult:
    """Combined output of submitting one kiln firing cycle through all pipeline stages."""

    receipt: CommitReceipt
    accepted_samples: int
    masked_samples: int
    digest_hash: str
    mean_mse: str
    warp_decision: WarpGateDecision
    model_state: ShrinkageModelState
    cycle_key: str | None = None
    cycle_status: str | None = None
    grouping_decision: dict[str, Any] | None = None

    def to_dict(self) -> dict[str, object]:
        return {
            "batch_key": self.receipt.batch_key,
            "status": self.receipt.status,
            "generation": self.receipt.generation,
            "epoch": self.receipt.epoch,
            "payload_hash": self.receipt.payload_hash,
            "accepted_samples": self.accepted_samples,
            "masked_samples": self.masked_samples,
            "digest_hash": self.digest_hash,
            "mean_mse": self.mean_mse,
            "warp_decision": self.warp_decision.to_dict(),
            "model_state": self.model_state.to_dict(),
            "cycle_key": self.cycle_key,
            "cycle_status": self.cycle_status,
            "grouping_decision": self.grouping_decision,
        }


class ZishaKilnPipeline:
    """Coordinates intake, scaling, folding, gradient steps, drift gating, and WAL ledger."""

    def __init__(self, db_path: str | Path = ":memory:", config: dict[str, Any] | None = None) -> None:
        cfg = config or load_default_config()
        self._cfg = cfg
        self._rule_version = str(cfg["rule_version"])
        self._prec = int(cfg["decimal_precision"])
        self._q_scale = Decimal(str(cfg["quantize_scale"]))
        self._base_gate_cfg = cfg["drift_gate"]
        self._grouping_cfg = cfg.get("car_grouping", {})
        w = [Decimal(str(x)) for x in cfg["initial_weights"]]

        self._call_lock = threading.RLock()
        self._intake = KilnCarIntakeService(
            IntakeConfig(Decimal(str(cfg["sensor_sentinel_value"])), decimal_prec=self._prec)
        )
        self._scaler = ClayShrinkScaleService(
            ClayScaleConfig(self._prec, self._q_scale, rule_version=self._rule_version)
        )
        self._fold = SaggarShardFoldService(FoldConfig(self._prec, self._q_scale))
        genesis = LedgerGenerationRecord(
            0, self._rule_version, (w[0], w[1], w[2], w[3]), Decimal(str(cfg["initial_bias"])),
            0, (Decimal("0"),) * 4, (Decimal("1"),) * 4, Decimal("0"), -1, int(time.time()),
        )
        self._ledger = KilnCkptLedgerService(db_path=db_path, genesis_record=genesis)
        active = self._ledger.get_state_view().active_record
        self._grad = FiringGradStepService(
            ShrinkageModelState(
                active.generation, active.rule_version, active.weights, active.bias, active.step_index
            ),
            GradStepConfig(
                Decimal(str(cfg["initial_learning_rate"])), Decimal(str(cfg["thermal_lr_decay"])),
                Decimal(str(cfg["max_grad_norm"])), self._prec, self._q_scale,
            ),
            fold_service=self._fold,
        )
        self._gate = WarpDriftGateService(self._build_gate_policy(active.generation, active.rule_version))
        self._grouping = CarGroupingPolicyService(self._build_grouping_policy_config())
        self._cycle_resume = KilnCycleResumeService(self._ledger)
        self._probe = FiringParityProbeService(rule_version=self._rule_version)

    def close(self) -> None:
        self._ledger.close()

    # ------------------------------------------------------------------
    # Configuration and state synchronization
    # ------------------------------------------------------------------

    def _build_gate_policy(self, generation: int, rule_version: str) -> DriftGatePolicy:
        g = self._base_gate_cfg
        return DriftGatePolicy(
            rule_version, generation, Decimal(str(g["max_warp_threshold"])),
            Decimal(str(g["outlier_z_threshold"])), Decimal(str(g["quarantine_residual_limit"])),
            Decimal(str(g["temperature"])), self._prec, self._q_scale,
        )

    def _build_grouping_policy_config(self) -> CarGroupingPolicyConfig:
        g = self._grouping_cfg or {}
        return CarGroupingPolicyConfig(
            rule_version=str(g.get("rule_version", self._rule_version)),
            schedule_pressure_threshold=Decimal(str(g.get("schedule_pressure_threshold", "0.70"))),
            crosstalk_risk_threshold=Decimal(str(g.get("crosstalk_risk_threshold", "0.60"))),
            crosstalk_spread_scale=Decimal(str(g.get("crosstalk_spread_scale", "0.50"))),
            schedule_baseline_pressure=Decimal(str(g.get("schedule_baseline_pressure", "0.35"))),
            quarantine_risk_floor=Decimal(str(g.get("quarantine_risk_floor", "0.60"))),
            decimal_prec=self._prec,
            quantize_scale=self._q_scale,
        )

    @property
    def grouping_policy(self) -> CarGroupingPolicyService:
        """Public access to the mixed/separate grouping policy service."""
        return self._grouping

    @property
    def cycle_resume(self) -> KilnCycleResumeService:
        """Public access to the crash-safe cycle accumulation service."""
        return self._cycle_resume

    def _compute_payload_hash(
        self, raw_samples: Sequence[KilnSampleRaw], cycle_cutoff_ts: int
    ) -> str:
        """Canonical receipt fingerprint over screened valid content.

        Retained as a compatibility entry point for callers/tests that previously
        used the raw-row hash; empty slots and expired readings are now masked
        before hashing so supplements with padding do not create conflicts.
        """
        ing = self._intake.ingest_batch(raw_samples, cycle_cutoff_ts=cycle_cutoff_ts)
        return compute_canonical_payload_hash(ing.samples, cycle_cutoff_ts)

    def _sync_modules_to_record(self, rec: LedgerGenerationRecord) -> int:
        snap = ClayScaleSnapshot(
            rec.rule_version, rec.generation, 0, rec.scaler_means, rec.scaler_stds, (False,) * 4, False
        )
        self._scaler.reset_for_rollback(rec.generation, rec.rule_version, snap)
        model = ShrinkageModelState(
            rec.generation, rec.rule_version, rec.weights, rec.bias, rec.step_index
        )
        discarded = self._grad.rollback_to_snapshot(model)
        self._gate.apply_policy(self._build_gate_policy(rec.generation, rec.rule_version))
        return discarded

    @staticmethod
    def _model_state_from_record(rec: LedgerGenerationRecord) -> ShrinkageModelState:
        return ShrinkageModelState(
            rec.generation, rec.rule_version, rec.weights, rec.bias, rec.step_index
        )

    @staticmethod
    def _warp_from_dict(data: dict[str, Any]) -> WarpGateDecision:
        return WarpGateDecision(
            generation=int(data["generation"]),
            rule_version=str(data["rule_version"]),
            passed=bool(data["passed"]),
            weighted_warp_score=Decimal(str(data["weighted_warp_score"])),
            shard_weights={k: Decimal(str(v)) for k, v in (data.get("shard_weights") or {}).items()},
            quarantined_cars=tuple(data.get("quarantined_cars") or ()),
            active_cars=tuple(data.get("active_cars") or ()),
            reason=str(data.get("reason", "")),
        )

    def _stored_result(
        self, receipt: CommitReceipt
    ) -> tuple[str, str, WarpGateDecision, dict[str, Any] | None]:
        """Reconstruct canonical execution outputs stored with a commit."""
        raw = self._ledger.get_commit_result_json(receipt.batch_key)
        if not raw:
            rec = self._ledger.get_generation(receipt.generation)
            return "", "0", WarpGateDecision(
                rec.generation, rec.rule_version, True, rec.warp_score, {}, (), (), "replayed"
            ), None
        payload = json.loads(raw)
        warp = self._warp_from_dict(payload.get("warp_decision") or {})
        return (
            str(payload.get("digest_hash", "")),
            str(payload.get("mean_mse", "0")),
            warp,
            payload.get("grouping_decision"),
        )

    # ------------------------------------------------------------------
    # Public submission interface (unchanged endpoint, extended options)
    # ------------------------------------------------------------------

    def submit_firing_cycle(
        self,
        batch_key: str,
        raw_samples: Sequence[KilnSampleRaw],
        cycle_cutoff_ts: int,
        expected_generation: int,
        micro_batch_size: int | None = None,
        shard_by_car: bool = False,
        cycle_key: str | None = None,
        cycle_complete: bool = False,
        grouping: str | None = None,
        schedule_context: dict[str, Any] | None = None,
        cycle_id: str | None = None,
        kiln_cycle_id: str | None = None,
        complete: bool = False,
        is_final: bool = False,
        final: bool = False,
        car_grouping: str | None = None,
        **_extra: Any,
    ) -> CycleExecutionResult | CycleChunkResult:
        """Screen and submit a batch, optionally accumulating a resumable kiln cycle.

        Keyword aliases (``cycle_id``/``kiln_cycle_id``, ``complete``/
        ``is_final``/``final``, ``car_grouping``) are accepted so callers using
        the HTTP JSON field names of different deployments keep working. Additional
        cycle-vocabulary aliases (``cycle``/``kiln_cycle``/``cycle_no``/
        ``resume_key`` and completion markers such as ``last_batch``) are also
        honoured when supplied via keyword.
        """
        if not batch_key.strip():
            raise ValueError("batch_key must be non-empty")

        extra_cycle_key = _first_nonempty_kwarg(
            _extra, ("cycle_key", "cycle", "kiln_cycle", "cycle_no", "cycle_code",
                     "kiln_cycle_no", "firing_cycle_id", "resume_key", "cycle_name",
                     "cycle_batch_key", "yao_ci_id"),
        )
        extra_complete = _truthy_kwarg(
            _extra, ("cycle_complete", "is_complete", "cycle_finalized", "last_chunk",
                      "is_last", "finish_cycle", "last_batch", "is_last_batch",
                      "cycle_done", "done", "end_of_cycle"),
        )
        extra_grouping = _first_nonempty_kwarg(
            _extra, ("grouping", "processing_mode", "car_strategy", "mix_mode", "strategy"),
        )
        extra_schedule = _schedule_context_from_kwargs(_extra)

        resolved_cycle_key = (
            cycle_key or cycle_id or kiln_cycle_id or extra_cycle_key or ""
        ).strip() or None
        resolved_complete = bool(cycle_complete or complete or is_final or final or extra_complete)
        resolved_grouping = normalize_grouping_mode(grouping or car_grouping or extra_grouping)
        if schedule_context is not None:
            merged_schedule = dict(schedule_context)
            if extra_schedule:
                merged_schedule.update(extra_schedule)
            schedule_context = merged_schedule
        elif extra_schedule:
            schedule_context = extra_schedule

        with self._call_lock:
            ing = self._intake.ingest_batch(raw_samples, cycle_cutoff_ts=cycle_cutoff_ts)
            if ing.report.accepted_count == 0:
                raise ValueError("No valid firing samples remained after causal/sentinel screening")

            if resolved_cycle_key is not None:
                return self._submit_cycle_fragment(
                    cycle_key=resolved_cycle_key,
                    submission_batch_key=batch_key,
                    ing=ing,
                    cutoff_ts=cycle_cutoff_ts,
                    expected_generation=expected_generation,
                    complete=resolved_complete,
                    grouping=resolved_grouping,
                    micro_batch_size=micro_batch_size,
                    shard_by_car=shard_by_car,
                    schedule_context=schedule_context,
                )

            return self._submit_direct_batch(
                batch_key=batch_key,
                ing=ing,
                cutoff_ts=cycle_cutoff_ts,
                expected_generation=expected_generation,
                micro_batch_size=micro_batch_size,
                shard_by_car=shard_by_car,
                grouping=resolved_grouping,
                schedule_context=schedule_context,
            )

    # ------------------------------------------------------------------
    # Direct (single-call) batch path with canonical receipt idempotency
    # ------------------------------------------------------------------

    def _submit_direct_batch(
        self,
        *,
        batch_key: str,
        ing: Any,
        cutoff_ts: int,
        expected_generation: int,
        micro_batch_size: int | None,
        shard_by_car: bool,
        grouping: str | None,
        schedule_context: dict[str, Any] | None,
    ) -> CycleExecutionResult:
        content_hash = compute_canonical_payload_hash(ing.samples, cutoff_ts)

        # Fast idempotent path: a known key with canonically identical content
        # replays the original booked result without retraining. Padding and
        # expired rows are already excluded from the fingerprint.
        replay = self._ledger.replay_receipt_if_hash_matches(batch_key, content_hash)
        if replay is not None:
            digest, mean_mse, warp, grouping_dict = self._stored_result(replay)
            rec = self._ledger.get_generation(replay.generation)
            return CycleExecutionResult(
                receipt=replay,
                accepted_samples=ing.report.accepted_count,
                masked_samples=ing.report.total_received - ing.report.accepted_count,
                digest_hash=digest,
                mean_mse=mean_mse,
                warp_decision=warp,
                model_state=self._model_state_from_record(rec),
                grouping_decision=grouping_dict,
            )

        prev_head = self._ledger.get_state_view()
        decision: CarGroupingDecision | None = None
        if grouping and grouping != AUTO_GROUPING:
            decision = self._grouping.decide(
                CarGroupingContext.from_dict(
                    batch_key,
                    {**(schedule_context or {}), "grouping": grouping, "cycle_key": batch_key},
                )
            )
            self._ledger.record_grouping_decision(
                cycle_key=batch_key,
                rule_version=decision.rule_version,
                chosen_mode=decision.chosen_mode,
                reason_code=decision.reason_code,
                rationale=decision.rationale,
                schedule_pressure=decision.schedule_pressure,
                crosstalk_risk=decision.crosstalk_risk,
                scores_json=json.dumps(
                    {k: str(v) for k, v in decision.scores.items()}, sort_keys=True
                ),
                context_json=json.dumps(schedule_context or {}, sort_keys=True),
            )

        if decision is not None and decision.chosen_mode == SEPARATE_CARS:
            groups = tuple(ing.shards.values()) if ing.shards else self._intake.partition_by_kiln_car(ing.samples)
        elif decision is not None and decision.chosen_mode == MIXED_CARS and micro_batch_size:
            groups = self._intake.chunk_micro_batches(ing.samples, micro_batch_size)
        elif shard_by_car:
            groups = tuple(ing.shards.values())
        elif micro_batch_size is not None and micro_batch_size > 0:
            groups = self._intake.chunk_micro_batches(ing.samples, micro_batch_size)
        else:
            groups = (ing.samples,)

        merged_bucket = self._scaler.merge_buckets(
            [self._scaler.build_bucket(g, generation=prev_head.active_generation) for g in groups],
            generation=prev_head.active_generation,
        )
        snapshot = self._scaler.finalize_snapshot(merged_bucket)

        self._sync_modules_to_record(prev_head.active_record)
        all_norm: list[Any] = []
        try:
            for idx, group in enumerate(groups):
                norm_g = self._scaler.transform_samples(group, snapshot)
                all_norm.extend(norm_g)
                self._grad.stage_micro_batch(f"{batch_key}-mb-{idx}", norm_g, prev_head.active_generation)
            grad_res = self._grad.commit_accumulated_step(prev_head.active_generation)
            self._gate.apply_policy(self._build_gate_policy(grad_res.next_generation, self._rule_version))
            warp = self._gate.evaluate_cycle(
                self._gate.compute_shard_metrics(all_norm, grad_res.new_state),
                grad_res.next_generation,
                self._rule_version,
            )
            new_rec = LedgerGenerationRecord(
                grad_res.next_generation, self._rule_version, grad_res.new_state.weights,
                grad_res.new_state.bias, grad_res.new_state.step_index, snapshot.means, snapshot.stds,
                warp.weighted_warp_score, prev_head.active_generation, cutoff_ts,
            )
            result_json = json.dumps(
                {
                    "digest_hash": grad_res.digest_hash,
                    "mean_mse": str(grad_res.mean_mse),
                    "warp_decision": warp.to_dict(),
                    "grouping_decision": decision.to_dict() if decision is not None else None,
                    "topology": "separate_cars" if (decision and decision.chosen_mode == SEPARATE_CARS)
                    else ("micro" if len(groups) > 1 else "single"),
                },
                sort_keys=True,
            )
            receipt = self._ledger.commit_generation(
                batch_key, content_hash, expected_generation, new_rec,
                ing.report.accepted_count, result_json=result_json,
            )
        except Exception:
            self._sync_modules_to_record(prev_head.active_record)
            raise

        if receipt.status == "idempotent_replay":
            digest, mean_mse, warp, grouping_dict = self._stored_result(receipt)
            rec = self._ledger.get_generation(receipt.generation)
            model_state = self._model_state_from_record(rec)
            return CycleExecutionResult(
                receipt, ing.report.accepted_count,
                ing.report.total_received - ing.report.accepted_count,
                digest, mean_mse, warp, model_state, grouping_decision=grouping_dict,
            )

        return CycleExecutionResult(
            receipt, ing.report.accepted_count,
            ing.report.total_received - ing.report.accepted_count,
            grad_res.digest_hash, str(grad_res.mean_mse), warp, grad_res.new_state,
            grouping_decision=decision.to_dict() if decision is not None else None,
        )

    # ------------------------------------------------------------------
    # Kiln-cycle resume mode (fragment buffering + whole-kiln finalize)
    # ------------------------------------------------------------------

    def _submit_cycle_fragment(
        self,
        *,
        cycle_key: str,
        submission_batch_key: str,
        ing: Any,
        cutoff_ts: int,
        expected_generation: int,
        complete: bool,
        grouping: str | None,
        micro_batch_size: int | None,
        shard_by_car: bool,
        schedule_context: dict[str, Any] | None,
    ) -> CycleChunkResult | CycleExecutionResult:
        chunk_hash = self._cycle_resume.fingerprint_chunk(ing, cutoff_ts)
        existing = self._cycle_resume.get_state(cycle_key)
        base_generation = existing.base_generation if existing is not None else int(expected_generation)
        rule_version = existing.rule_version if existing is not None else self._rule_version

        ack = self._cycle_resume.buffer_fragment(
            cycle_key=cycle_key,
            chunk_hash=chunk_hash,
            submission_batch_key=submission_batch_key,
            cutoff_ts=cutoff_ts,
            base_generation=base_generation,
            rule_version=rule_version,
            ing=ing,
            context=schedule_context or {},
        )
        head_epoch = self._ledger.get_state_view().epoch
        fragment_receipt = CommitReceipt(
            submission_batch_key, base_generation, head_epoch, chunk_hash,
            CHUNK_BUFFERED_STATUS, ing.report.accepted_count,
        )

        if complete:
            return self._finalize_buffered_cycle(
                cycle_key=cycle_key,
                grouping=grouping or AUTO_GROUPING,
                micro_batch_size=micro_batch_size,
                shard_by_car=shard_by_car,
                schedule_context=schedule_context,
            )

        # Preliminary (non-persisted) trade-off view for the caller; the
        # authoritative, audit-recorded verdict is produced at finalize once
        # per-car residual evidence exists.
        prelim = self._grouping.decide(
            CarGroupingContext.from_dict(
                cycle_key,
                {
                    **(schedule_context or {}),
                    "grouping": grouping or AUTO_GROUPING,
                    "car_ids": sorted({s.kiln_car_id for s in ing.samples}),
                    "car_sample_counts": {
                        car: sum(1 for s in ing.samples if s.kiln_car_id == car)
                        for car in {s.kiln_car_id for s in ing.samples}
                    },
                },
            )
        )
        return CycleChunkResult(
            cycle_key=cycle_key,
            receipt=fragment_receipt,
            accepted_samples=ing.report.accepted_count,
            masked_samples=ing.report.total_received - ing.report.accepted_count,
            cycle_sample_count=ack.cycle_sample_count,
            chunk_count=ack.chunk_count,
            cycle_status=ack.cycle_status,
            chunk_hash=chunk_hash,
            is_new_chunk=ack.is_new_chunk,
            grouping_decision=prelim.to_dict(),
        )

    def finalize_cycle(
        self,
        cycle_key: str,
        expected_generation: int | None = None,
        micro_batch_size: int | None = None,
        shard_by_car: bool = False,
        grouping: str | None = AUTO_GROUPING,
        schedule_context: dict[str, Any] | None = None,
        **_extra: Any,
    ) -> CycleExecutionResult:
        """Finalize a buffered kiln cycle and book the single whole-kiln generation."""
        if not cycle_key.strip():
            raise ValueError("cycle_key must be non-empty")
        resolved_grouping = normalize_grouping_mode(
            grouping or _first_nonempty_kwarg(
                _extra, ("grouping", "car_grouping", "processing_mode", "car_strategy", "mix_mode", "strategy")
            )
        ) or AUTO_GROUPING
        extra_schedule = _schedule_context_from_kwargs(_extra)
        if schedule_context is not None:
            merged_context = dict(schedule_context)
            if extra_schedule:
                merged_context.update(extra_schedule)
            schedule_context = merged_context
        elif extra_schedule:
            schedule_context = extra_schedule
        with self._call_lock:
            return self._finalize_buffered_cycle(
                cycle_key=cycle_key,
                grouping=resolved_grouping,
                micro_batch_size=micro_batch_size,
                shard_by_car=shard_by_car,
                schedule_context=schedule_context,
                expected_generation=expected_generation,
            )

    def _finalize_buffered_cycle(
        self,
        *,
        cycle_key: str,
        grouping: str,
        micro_batch_size: int | None,
        shard_by_car: bool,
        schedule_context: dict[str, Any] | None,
        expected_generation: int | None = None,
    ) -> CycleExecutionResult:
        finalization = self._cycle_resume.build_finalization(cycle_key, context=schedule_context)
        base_gen = (
            int(expected_generation)
            if expected_generation is not None
            else finalization.base_generation
        )
        base_record = self._ledger.get_generation(base_gen)
        samples: tuple[MaskedSample, ...] = finalization.samples
        cutoff_ts = finalization.cutoff_ts

        # Whole-cycle shift-invariant moments and canonical normalization.
        snapshot = self._scaler.finalize_snapshot(
            self._scaler.build_bucket(samples, generation=base_gen, rule_version=finalization.rule_version)
        )
        all_norm = self._scaler.transform_samples(samples, snapshot)

        # Crosstalk evidence under the cycle's pinned base model, then the
        # deterministic mixed/separate verdict (persisted with the commit).
        base_state = self._model_state_from_record(base_record)
        base_metrics = self._gate.compute_shard_metrics(all_norm, base_state)
        quarantined = self._gate.identify_quarantined_cars(base_metrics)
        merged_context_data = dict(finalization.context or {})
        if schedule_context:
            merged_context_data.update(schedule_context)
        context = CarGroupingContext.from_dict(
            cycle_key,
            {
                **merged_context_data,
                "car_ids": [m.kiln_car_id for m in base_metrics],
                "car_sample_counts": {m.kiln_car_id: m.sample_count for m in base_metrics},
                "car_mean_residuals": {m.kiln_car_id: m.mean_abs_residual for m in base_metrics},
                "quarantined_cars": list(quarantined),
                "grouping": grouping,
                "rule_version": finalization.rule_version,
            },
        )
        decision = self._grouping.decide(context)
        decision_record = GroupingDecisionRecord(
            decision_id=0,
            cycle_key=cycle_key,
            rule_version=decision.rule_version,
            chosen_mode=decision.chosen_mode,
            reason_code=decision.reason_code,
            rationale=decision.rationale,
            schedule_pressure=decision.schedule_pressure,
            crosstalk_risk=decision.crosstalk_risk,
            scores_json=json.dumps({k: str(v) for k, v in decision.scores.items()}, sort_keys=True),
            context_json=json.dumps(merged_context_data, sort_keys=True),
            created_ts=int(time.time()),
        )

        # Restore the pinned base weights and discard any stray staged state.
        self._sync_modules_to_record(base_record)

        groups = self._groups_for_norm(
            all_norm,
            mode=decision.chosen_mode,
            micro_batch_size=micro_batch_size,
            shard_by_car=shard_by_car,
        )
        stage_prefix = f"{cycle_key}-{decision.chosen_mode}"
        try:
            for idx, group in enumerate(groups):
                self._grad.stage_micro_batch(f"{stage_prefix}-{idx}", group, base_gen)
            grad_res = self._grad.commit_accumulated_step(base_gen)
            self._gate.apply_policy(
                self._build_gate_policy(grad_res.next_generation, self._rule_version)
            )
            warp = self._gate.evaluate_cycle(
                self._gate.compute_shard_metrics(all_norm, grad_res.new_state),
                grad_res.next_generation,
                self._rule_version,
            )
            new_rec = LedgerGenerationRecord(
                grad_res.next_generation, self._rule_version, grad_res.new_state.weights,
                grad_res.new_state.bias, grad_res.new_state.step_index, snapshot.means, snapshot.stds,
                warp.weighted_warp_score, base_gen, cutoff_ts,
            )
            chunk_rows = self._ledger.list_cycle_chunks(cycle_key)
            masked_total = sum(
                c.masked_padding + c.masked_future + c.masked_non_finite + c.masked_duplicate
                for c in chunk_rows
            )
            result_json = json.dumps(
                {
                    "digest_hash": grad_res.digest_hash,
                    "mean_mse": str(grad_res.mean_mse),
                    "warp_decision": warp.to_dict(),
                    "grouping_decision": decision.to_dict(),
                    "topology": decision.chosen_mode,
                    "fragment_count": len(chunk_rows),
                },
                sort_keys=True,
            )
            receipt = self._ledger.commit_cycle_finalization(
                cycle_key=cycle_key,
                content_hash=finalization.content_hash,
                expected_generation=base_gen,
                record=new_rec,
                sample_count=len(samples),
                grouping_mode=decision.chosen_mode,
                result_json=result_json,
                grouping_decision=decision_record,
            )
        except Exception:
            self._sync_modules_to_record(base_record)
            raise

        if receipt.status == "idempotent_replay":
            digest, mean_mse, warp, grouping_dict = self._stored_result(receipt)
            rec = self._ledger.get_generation(receipt.generation)
            latest_decisions = self._ledger.list_grouping_decisions(cycle_key)
            grouping_out = grouping_dict
            if grouping_out is None and latest_decisions:
                grouping_out = latest_decisions[-1].to_dict()
            return CycleExecutionResult(
                receipt, len(samples), masked_total, digest, mean_mse, warp,
                self._model_state_from_record(rec),
                cycle_key=cycle_key, cycle_status="finalized", grouping_decision=grouping_out,
            )

        return CycleExecutionResult(
            receipt, len(samples), masked_total, grad_res.digest_hash, str(grad_res.mean_mse),
            warp, grad_res.new_state,
            cycle_key=cycle_key, cycle_status="finalized",
            grouping_decision=decision.to_dict(),
        )

    @staticmethod
    def _groups_for_norm(
        all_norm: Sequence[Any],
        *,
        mode: str,
        micro_batch_size: int | None,
        shard_by_car: bool,
    ) -> tuple[tuple[Any, ...], ...]:
        """Partition normalized canonical samples according to the chosen topology."""
        if mode == SEPARATE_CARS or shard_by_car and mode != MIXED_CARS:
            buckets: dict[str, list[Any]] = {}
            for sample in all_norm:
                buckets.setdefault(sample.kiln_car_id, []).append(sample)
            return tuple(tuple(buckets[car]) for car in sorted(buckets))
        if micro_batch_size is not None and micro_batch_size > 0:
            return tuple(
                tuple(all_norm[i : i + micro_batch_size])
                for i in range(0, len(all_norm), micro_batch_size)
            )
        return (tuple(all_norm),)

    def decide_car_grouping(
        self, context: CarGroupingContext, *, persist: bool = True
    ) -> CarGroupingDecision:
        """Evaluate the mixed/separate policy and optionally audit the verdict."""
        decision = self._grouping.decide(context)
        if persist and context.cycle_key:
            self._ledger.record_grouping_decision(
                cycle_key=decision.cycle_key,
                rule_version=decision.rule_version,
                chosen_mode=decision.chosen_mode,
                reason_code=decision.reason_code,
                rationale=decision.rationale,
                schedule_pressure=decision.schedule_pressure,
                crosstalk_risk=decision.crosstalk_risk,
                scores_json=json.dumps({k: str(v) for k, v in decision.scores.items()}, sort_keys=True),
                context_json=json.dumps(
                    {
                        "car_ids": list(context.car_ids),
                        "quarantined_cars": list(context.quarantined_cars),
                        "requested_mode": context.requested_mode,
                    },
                    sort_keys=True,
                ),
            )
        return decision

    # ------------------------------------------------------------------
    # Rollback, retraction, state, parity
    # ------------------------------------------------------------------

    def rollback_version(self, target_generation: int, expected_generation: int) -> dict[str, object]:
        """Roll back ledger and atomically reset scaler, gradient, and drift-gate modules."""
        with self._call_lock:
            rb: RollbackRecord = self._ledger.rollback_to_generation(target_generation, expected_generation)
            discarded = self._sync_modules_to_record(rb.restored_record)
            return {
                "from_generation": rb.from_generation,
                "to_generation": rb.to_generation,
                "epoch": rb.epoch,
                "rule_version": rb.rule_version,
                "fenced_commits": rb.fenced_commits,
                "discarded_staged_batches": discarded,
                "restored_record": rb.restored_record.to_dict(),
            }

    def retract_kiln_car(
        self,
        kiln_car_id: str,
        raw_samples: Sequence[KilnSampleRaw],
        cycle_cutoff_ts: int,
        expected_generation: int,
        reason: str = "late_car_retraction",
    ) -> tuple[RetractionDelta, int]:
        """Compute exact shard retraction delta and record retraction in WAL ledger."""
        ing = self._intake.ingest_batch(raw_samples, cycle_cutoff_ts=cycle_cutoff_ts)
        snap = self._scaler.finalize_snapshot(self._scaler.build_bucket(ing.samples, expected_generation))
        leaves = [
            FoldLeaf(s.canonical_key, s.kiln_car_id, s.norm_features, s.target)
            for s in self._scaler.transform_samples(ing.samples, snap)
        ]
        full_d = self._fold.fold_leaves("retract-base", leaves, expected_generation, self._rule_version, 4)
        delta = self._fold.retract_kiln_car(full_d, leaves, kiln_car_id)
        entry = self._ledger.retract_kiln_car(kiln_car_id, expected_generation, reason, cycle_cutoff_ts)
        return delta, entry.retraction_id

    def get_ledger_state(self) -> dict[str, object]:
        view = self._ledger.get_state_view()
        return {
            "active_generation": view.active_generation,
            "epoch": view.epoch,
            "rule_version": view.rule_version,
            "journal_mode": view.journal_mode,
            "committed_batches": view.committed_batches,
            "active_record": view.active_record.to_dict(),
            "retracted_cars": [
                {
                    "retraction_id": r.retraction_id, "kiln_car_id": r.kiln_car_id,
                    "generation": r.generation, "reason": r.reason, "created_ts": r.created_ts,
                }
                for r in view.retracted_cars
            ],
            "car_grouping_decisions": [d.to_dict() for d in view.grouping_decisions],
            "cycles": [c.to_dict() for c in view.cycles],
        }

    def get_cycle_state(self, cycle_key: str) -> dict[str, object]:
        """Return one cycle's resume state plus its fragment and decision audit."""
        state = self._cycle_resume.get_state(cycle_key)
        if state is None:
            raise CycleNotFoundError(f"Kiln cycle '{cycle_key}' not found")
        chunks = self._ledger.list_cycle_chunks(cycle_key)
        decisions = self._ledger.list_grouping_decisions(cycle_key)
        return {
            "cycle": state.to_dict(),
            "chunks": [
                {
                    "chunk_hash": c.chunk_hash,
                    "submission_batch_key": c.submission_batch_key,
                    "accepted_count": c.accepted_count,
                    "masked_padding": c.masked_padding,
                    "masked_future": c.masked_future,
                    "masked_non_finite": c.masked_non_finite,
                    "masked_duplicate": c.masked_duplicate,
                    "created_ts": c.created_ts,
                }
                for c in chunks
            ],
            "grouping_decisions": [d.to_dict() for d in decisions],
        }

    def run_parity_audit(
        self, raw_samples: Sequence[KilnSampleRaw] | None = None, cycle_cutoff_ts: int = 1700010000
    ) -> ParityAuditReport:
        return self._probe.run_six_mode_parity(raw_samples=raw_samples, cycle_cutoff_ts=cycle_cutoff_ts)

    # Descriptive aliases for callers that speak the cycle-resume vocabulary.
    submit_cycle_batch = submit_firing_cycle
    finalize_kiln_cycle = finalize_cycle
