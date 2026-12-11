"""Contracts for crash-safe kiln-cycle (整窑) fragment accumulation."""

from __future__ import annotations

from dataclasses import dataclass, field
from decimal import Decimal
from typing import Any

from ..kiln_ckpt_ledger.contracts import CommitReceipt


CYCLE_OPEN = "open"
CYCLE_FINALIZED = "finalized"
CHUNK_BUFFERED_STATUS = "cycle_chunk_buffered"


@dataclass(frozen=True)
class CycleChunkResult:
    """Response returned for one buffered (non-finalized) cycle fragment.

    It mirrors :class:`~zisha_kiln_align.pipeline.CycleExecutionResult` enough for
    the HTTP/CLI layer to serialize uniformly while carrying cycle resume state.
    """

    cycle_key: str
    receipt: CommitReceipt
    accepted_samples: int
    masked_samples: int
    cycle_sample_count: int
    chunk_count: int
    cycle_status: str = CYCLE_OPEN
    chunk_hash: str = ""
    is_new_chunk: bool = True
    grouping_decision: dict[str, Any] | None = None
    digest_hash: str | None = None
    mean_mse: str | None = None
    warp_decision: dict[str, Any] | None = None
    model_state: dict[str, Any] | None = None

    def to_dict(self) -> dict[str, object]:
        """Serialize the fragment acknowledgement into JSON-compatible primitives."""
        return {
            "batch_key": self.receipt.batch_key,
            "status": self.receipt.status,
            "cycle_status": self.cycle_status,
            "cycle_key": self.cycle_key,
            "generation": self.receipt.generation,
            "epoch": self.receipt.epoch,
            "payload_hash": self.receipt.payload_hash,
            "chunk_hash": self.chunk_hash or self.receipt.payload_hash,
            "is_new_chunk": self.is_new_chunk,
            "accepted_samples": self.accepted_samples,
            "masked_samples": self.masked_samples,
            "cycle_sample_count": self.cycle_sample_count,
            "chunk_count": self.chunk_count,
            "digest_hash": self.digest_hash,
            "mean_mse": self.mean_mse,
            "warp_decision": self.warp_decision,
            "model_state": self.model_state,
            "grouping_decision": self.grouping_decision,
        }


@dataclass(frozen=True)
class CycleFinalization:
    """Everything the pipeline needs to book one whole-kiln cycle generation."""

    cycle_key: str
    samples: tuple[Any, ...]  # tuple[MaskedSample, ...]
    content_hash: str
    cutoff_ts: int
    base_generation: int
    rule_version: str
    context: dict[str, Any] = field(default_factory=dict)
