"""Canonical content fingerprinting for idempotent kiln-batch receipts.

The receipt fingerprint must describe the *valid firing content* of a kiln
batch, not the raw wire payload. Empty saggar slots (``is_padding`` / blank
keys / negative positions), causal-expired readings, sensor sentinels, and
non-finite values are masked before fingerprinting, so a late supplement that
only adds empty slots or expired telemetry reproduces the same receipt hash.

Decimal values are canonicalized by ``normalize()`` + fixed-point formatting so
numerically equal readings encoded as ``15.0`` / ``15.00`` / ``"15"`` share a
fingerprint.
"""

from __future__ import annotations

import hashlib
import json
from decimal import Decimal
from typing import Sequence

from .contracts import MaskedSample

CANONICAL_SEPARATOR = "\x1f"


def canonical_decimal_text(value: Decimal) -> str:
    """Return a scale-independent fixed-point textual form of a Decimal."""
    normalized = value.normalize()
    text = format(normalized, "f")
    # normalize() can turn signed zeros into "-0"; collapse them.
    if text in ("-0", "-0.0", "-0.00") or (text.startswith("-0.") and set(text[2:]) == {"0"}):
        return text.lstrip("-")
    return text


def canonical_sample_row(sample: MaskedSample) -> list[object]:
    """Build the hashable canonical row for one screened sample."""
    return [
        sample.kiln_car_id,
        int(sample.saggar_pos),
        sample.sample_id,
        int(sample.event_ts),
        [canonical_decimal_text(v) for v in sample.features],
        canonical_decimal_text(sample.target),
        sample.clay_batch_code,
    ]


def canonical_samples_payload(
    samples: Sequence[MaskedSample],
    cycle_cutoff_ts: int | None = None,
) -> dict[str, object]:
    """Build the deterministic JSON-envelope used for receipt hashing.

    Samples are expected in canonical key order (as produced by
    :meth:`KilnCarIntakeService.ingest_batch`); the rows are sorted again here
    defensively so callers may pass any ordering.
    """
    ordered = sorted(samples, key=lambda s: s.canonical_key)
    rows = [canonical_sample_row(s) for s in ordered]
    envelope: dict[str, object] = {"rows": rows}
    if cycle_cutoff_ts is not None:
        envelope["cutoff"] = int(cycle_cutoff_ts)
    return envelope


def compute_canonical_payload_hash(
    samples: Sequence[MaskedSample],
    cycle_cutoff_ts: int | None = None,
) -> str:
    """Return the SHA-256 fingerprint of screened canonical batch content."""
    payload = canonical_samples_payload(samples, cycle_cutoff_ts)
    encoded = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode(
        "utf-8"
    )
    return hashlib.sha256(encoded).hexdigest()


def canonical_key_text(key: tuple[str, int, str]) -> str:
    """Encode a canonical key as a stable SQLite primary-key text."""
    return CANONICAL_SEPARATOR.join((key[0], str(int(key[1])), key[2]))
