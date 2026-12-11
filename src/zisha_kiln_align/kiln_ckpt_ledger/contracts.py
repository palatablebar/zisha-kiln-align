"""Contracts for SQLite WAL kiln checkpoint ledger, idempotency, and rollback."""

from __future__ import annotations

import json
from dataclasses import dataclass
from decimal import Decimal


class OptimisticGenerationConflictError(RuntimeError):
    """Raised when a commit or rollback observes a stale expected generation."""


class IdempotencyPayloadConflictError(RuntimeError):
    """Raised when a reused batch_key carries a conflicting payload hash."""


class LedgerNotFoundError(LookupError):
    """Raised when a requested generation snapshot does not exist in the ledger."""


class CycleNotFoundError(LookupError):
    """Raised when a kiln-cycle resume/finalize references an unknown cycle key."""


@dataclass(frozen=True)
class LedgerGenerationRecord:
    """Persisted checkpoint snapshot for one kiln firing model generation."""

    generation: int
    rule_version: str
    weights: tuple[Decimal, Decimal, Decimal, Decimal]
    bias: Decimal
    step_index: int
    scaler_means: tuple[Decimal, Decimal, Decimal, Decimal]
    scaler_stds: tuple[Decimal, Decimal, Decimal, Decimal]
    warp_score: Decimal
    parent_generation: int
    created_ts: int

    def to_dict(self) -> dict[str, object]:
        return {
            "generation": self.generation, "rule_version": self.rule_version,
            "weights": [str(w) for w in self.weights], "bias": str(self.bias),
            "step_index": self.step_index, "scaler_means": [str(v) for v in self.scaler_means],
            "scaler_stds": [str(v) for v in self.scaler_stds],
            "warp_score": str(self.warp_score), "parent_generation": self.parent_generation,
            "created_ts": self.created_ts,
        }


@dataclass(frozen=True)
class CommitReceipt:
    """Result of committing or replaying a firing batch against the WAL ledger."""

    batch_key: str
    generation: int
    epoch: int
    payload_hash: str
    status: str
    sample_count: int


@dataclass(frozen=True)
class RetractionEntry:
    """Recorded late kiln-car retraction bound to a ledger generation."""

    retraction_id: int
    kiln_car_id: str
    generation: int
    reason: str
    created_ts: int


@dataclass(frozen=True)
class RollbackRecord:
    """Audit summary returned after rolling the ledger back to a prior generation."""

    from_generation: int
    to_generation: int
    epoch: int
    rule_version: str
    restored_record: LedgerGenerationRecord
    fenced_commits: int


@dataclass(frozen=True)
class LedgerStateView:
    """Snapshot of the ledger head, active generation, and audit counts."""

    active_generation: int
    epoch: int
    rule_version: str
    journal_mode: str
    active_record: LedgerGenerationRecord
    committed_batches: int
    retracted_cars: tuple[RetractionEntry, ...]
    grouping_decisions: tuple["GroupingDecisionRecord", ...] = ()
    cycles: tuple["CycleStateRecord", ...] = ()


@dataclass(frozen=True)
class CycleStateRecord:
    """Persistent resume state for one kiln cycle (整窑) assembled from chunks."""

    cycle_key: str
    base_generation: int
    rule_version: str
    cutoff_ts: int
    status: str  # "open" | "finalized"
    chunk_count: int
    sample_count: int
    content_hash: str | None
    final_generation: int | None
    grouping_mode: str | None
    context_json: str
    created_ts: int
    updated_ts: int

    def to_dict(self) -> dict[str, object]:
        """Serialize cycle state into JSON-compatible primitives."""
        return {
            "cycle_key": self.cycle_key,
            "base_generation": self.base_generation,
            "rule_version": self.rule_version,
            "cycle_cutoff_ts": self.cutoff_ts,
            "status": self.status,
            "chunk_count": self.chunk_count,
            "sample_count": self.sample_count,
            "content_hash": self.content_hash,
            "final_generation": self.final_generation,
            "grouping_mode": self.grouping_mode,
            "created_ts": self.created_ts,
            "updated_ts": self.updated_ts,
        }


@dataclass(frozen=True)
class CycleChunkRecord:
    """Audit row for one idempotently accepted cycle fragment."""

    cycle_key: str
    chunk_hash: str
    submission_batch_key: str
    accepted_count: int
    masked_padding: int
    masked_future: int
    masked_non_finite: int
    masked_duplicate: int
    cutoff_ts: int
    created_ts: int


@dataclass(frozen=True)
class CycleSampleRecord:
    """One canonical screened sample persisted for crash-safe cycle reassembly."""

    cycle_key: str
    sample_key: str
    kiln_car_id: str
    saggar_pos: int
    sample_id: str
    event_ts: int
    features: tuple[Decimal, Decimal, Decimal, Decimal]
    target: Decimal
    clay_batch_code: str


@dataclass(frozen=True)
class CycleChunkAck:
    """Outcome of buffering one cycle fragment (idempotent on canonical hash)."""

    cycle_key: str
    chunk_hash: str
    is_new_chunk: bool
    inserted_samples: int
    cycle_sample_count: int
    chunk_count: int
    cycle_status: str
    base_generation: int


@dataclass(frozen=True)
class GroupingDecisionRecord:
    """Append-only audit row recording a mixed/separate grouping trade-off."""

    decision_id: int
    cycle_key: str
    rule_version: str
    chosen_mode: str
    reason_code: str
    rationale: str
    schedule_pressure: Decimal
    crosstalk_risk: Decimal
    scores_json: str
    context_json: str
    created_ts: int

    def to_dict(self) -> dict[str, object]:
        """Serialize the audit decision into JSON-compatible primitives."""
        return {
            "decision_id": self.decision_id,
            "cycle_key": self.cycle_key,
            "rule_version": self.rule_version,
            "chosen_mode": self.chosen_mode,
            "reason_code": self.reason_code,
            "rationale": self.rationale,
            "schedule_pressure": str(self.schedule_pressure),
            "crosstalk_risk": str(self.crosstalk_risk),
            "scores": json.loads(self.scores_json) if self.scores_json else {},
            "created_ts": self.created_ts,
        }
