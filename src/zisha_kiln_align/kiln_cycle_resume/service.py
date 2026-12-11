"""Crash-safe kiln-cycle fragment accumulation and canonical reassembly.

The service persists every screened fragment into the WAL ledger so that a power
loss / process restart can resume the same 窑次 without re-processing or losing
samples. Fragments are idempotent by their canonical content hash (empty slots
and expired readings never enter the fingerprint), and reassembly returns the
same canonically ordered :class:`MaskedSample` tuple a single whole-kiln
submission would have screened.
"""

from __future__ import annotations

import json
from typing import Any, Sequence

from ..kiln_car_intake.canonical import compute_canonical_payload_hash
from ..kiln_car_intake.contracts import IntakeBatchResult, MaskedSample
from ..kiln_ckpt_ledger.contracts import CycleChunkAck, CycleSampleRecord, CycleStateRecord
from ..kiln_ckpt_ledger.service import KilnCkptLedgerService
from .contracts import CycleFinalization


class KilnCycleResumeService:
    """Coordinates cycle chunk persistence and restart-safe sample reassembly."""

    def __init__(self, ledger: KilnCkptLedgerService) -> None:
        self._ledger = ledger

    @property
    def ledger(self) -> KilnCkptLedgerService:
        return self._ledger

    def fingerprint_chunk(self, ing: IntakeBatchResult, cutoff_ts: int) -> str:
        """Canonical hash of one screened fragment (padding/expired excluded)."""
        return compute_canonical_payload_hash(ing.samples, cutoff_ts)

    def fingerprint_cycle(self, samples: Sequence[MaskedSample], cutoff_ts: int) -> str:
        """Canonical hash of the reassembled whole kiln."""
        return compute_canonical_payload_hash(tuple(samples), cutoff_ts)

    def get_state(self, cycle_key: str) -> CycleStateRecord | None:
        return self._ledger.get_cycle_state(cycle_key)

    def buffer_fragment(
        self,
        *,
        cycle_key: str,
        chunk_hash: str,
        submission_batch_key: str,
        cutoff_ts: int,
        base_generation: int,
        rule_version: str,
        ing: IntakeBatchResult,
        context: dict[str, Any] | None = None,
        created_ts: int | None = None,
    ) -> CycleChunkAck:
        """Persist one screened fragment and merge its canonical samples."""
        return self._ledger.record_cycle_chunk(
            cycle_key=cycle_key,
            chunk_hash=chunk_hash,
            submission_batch_key=submission_batch_key,
            cutoff_ts=cutoff_ts,
            base_generation=base_generation,
            rule_version=rule_version,
            report=ing.report,
            samples=ing.samples,
            context_json=json.dumps(context or {}, sort_keys=True, separators=(",", ":")),
            created_ts=created_ts,
        )

    def load_samples(self, cycle_key: str) -> tuple[MaskedSample, ...]:
        """Reassemble canonically ordered screened samples from the ledger."""
        records = self._ledger.list_cycle_samples(cycle_key)
        return tuple(self._to_masked_sample(row) for row in records)

    def build_finalization(
        self,
        cycle_key: str,
        cutoff_ts: int | None = None,
        context: dict[str, Any] | None = None,
    ) -> CycleFinalization:
        """Load a buffered cycle and compute its whole-kiln canonical hash."""
        state = self._ledger.get_cycle_state(cycle_key)
        if state is None:
            from ..kiln_ckpt_ledger.contracts import CycleNotFoundError

            raise CycleNotFoundError(f"Kiln cycle '{cycle_key}' has no buffered fragments")
        samples = self.load_samples(cycle_key)
        if not samples:
            raise ValueError(f"Kiln cycle '{cycle_key}' contains no valid samples after screening")
        effective_cutoff = int(cutoff_ts if cutoff_ts is not None else state.cutoff_ts)
        return CycleFinalization(
            cycle_key=cycle_key,
            samples=samples,
            content_hash=self.fingerprint_cycle(samples, effective_cutoff),
            cutoff_ts=effective_cutoff,
            base_generation=state.base_generation,
            rule_version=state.rule_version,
            context=context or json.loads(state.context_json or "{}"),
        )

    @staticmethod
    def _to_masked_sample(row: CycleSampleRecord) -> MaskedSample:
        return MaskedSample(
            canonical_key=(row.kiln_car_id, row.saggar_pos, row.sample_id),
            kiln_car_id=row.kiln_car_id,
            saggar_pos=row.saggar_pos,
            sample_id=row.sample_id,
            event_ts=row.event_ts,
            features=row.features,
            target=row.target,
            clay_batch_code=row.clay_batch_code,
        )
