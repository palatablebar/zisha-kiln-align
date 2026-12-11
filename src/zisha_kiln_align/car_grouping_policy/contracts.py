"""Contracts for deterministic mixed-car vs separate-car grouping decisions."""

from __future__ import annotations

from dataclasses import dataclass, field
from decimal import Decimal
from typing import Any, Mapping, Sequence

#: Fold every kiln car into one canonical reduction (schedule-friendly).
MIXED_CARS = "mixed_cars"
#: Fold each kiln car independently then merge shards (crosstalk-isolating).
SEPARATE_CARS = "separate_cars"
#: Let the policy score schedule pressure against crosstalk risk.
AUTO_GROUPING = "auto"

VALID_GROUPING_MODES = (AUTO_GROUPING, MIXED_CARS, SEPARATE_CARS)

# Reason codes recorded verbatim in the ledger audit table.
REASON_MIXED_SCHEDULE_PRESSURE = "mixed_schedule_pressure"
REASON_MIXED_LOW_CROSSTALK = "mixed_low_crosstalk"
REASON_MIXED_BALANCED_DEFAULT = "mixed_balanced_throughput"
REASON_SEPARATE_CROSSTALK_RISK = "separate_crosstalk_risk"
REASON_SEPARATE_QUARANTINE = "separate_quarantine_isolation"
REASON_EXPLICIT_MIXED = "explicit_mixed_override"
REASON_EXPLICIT_SEPARATE = "explicit_separate_override"

#: Wire aliases accepted from HTTP/CLI callers.
GROUPING_MODE_ALIASES: dict[str, str] = {
    "auto": AUTO_GROUPING,
    "automatic": AUTO_GROUPING,
    "mixed": MIXED_CARS,
    "mixed_car": MIXED_CARS,
    "mixed_cars": MIXED_CARS,
    "mix": MIXED_CARS,
    "mixed_processing": MIXED_CARS,
    "separate": SEPARATE_CARS,
    "separate_car": SEPARATE_CARS,
    "separate_cars": SEPARATE_CARS,
    "by_car": SEPARATE_CARS,
    "per_car": SEPARATE_CARS,
    "split": SEPARATE_CARS,
    "分车": SEPARATE_CARS,
    "混车": MIXED_CARS,
    "自动": AUTO_GROUPING,
}


def normalize_grouping_mode(value: str | None) -> str | None:
    """Map a caller-supplied grouping label to a canonical mode, or None."""
    if value is None:
        return None
    text = str(value).strip().lower()
    if not text:
        return None
    return GROUPING_MODE_ALIASES.get(text, text)


def clamp_unit(value: Decimal) -> Decimal:
    """Clamp a Decimal score into the closed unit interval."""
    if value < Decimal("0"):
        return Decimal("0")
    if value > Decimal("1"):
        return Decimal("1")
    return value


@dataclass(frozen=True)
class CarGroupingPolicyConfig:
    """Thresholds and scales for the mixed/separate trade-off policy."""

    rule_version: str = "kiln-rule-v1"
    schedule_pressure_threshold: Decimal = Decimal("0.70")
    crosstalk_risk_threshold: Decimal = Decimal("0.60")
    crosstalk_spread_scale: Decimal = Decimal("0.50")
    schedule_baseline_pressure: Decimal = Decimal("0.35")
    quarantine_risk_floor: Decimal = Decimal("0.60")
    decimal_prec: int = 34
    quantize_scale: Decimal = Decimal("0.000000000001")


@dataclass(frozen=True)
class CarGroupingContext:
    """Observable schedule and crosstalk signals for one kiln cycle."""

    cycle_key: str
    car_ids: tuple[str, ...] = ()
    car_sample_counts: Mapping[str, int] = field(default_factory=dict)
    #: Per-car mean absolute residual (Decimal or numeric) from a model pass.
    car_mean_residuals: Mapping[str, Decimal] = field(default_factory=dict)
    #: Cars already flagged by the warp drift gate.
    quarantined_cars: tuple[str, ...] = ()
    #: Explicit 0..1 schedule urgency (deadline pressure supplied by scheduler).
    schedule_pressure: Decimal | None = None
    schedule_urgency: Decimal | None = None
    schedule_deadline_ts: int | None = None
    now_ts: int | None = None
    estimated_remaining_samples: int = 0
    estimated_throughput_per_sec: Decimal | None = None
    #: Caller-forced mode (``mixed_cars`` / ``separate_cars``) or ``auto``.
    requested_mode: str = AUTO_GROUPING
    rule_version: str = "kiln-rule-v1"

    @classmethod
    def from_dict(cls, cycle_key: str, data: Mapping[str, Any]) -> "CarGroupingContext":
        """Build a context from a JSON-compatible payload (HTTP/CLI)."""

        def dec(name: str) -> Decimal | None:
            if name not in data or data[name] is None:
                return None
            return Decimal(str(data[name]))

        residuals_raw = data.get("car_mean_residuals") or data.get("car_residuals") or {}
        residuals: dict[str, Decimal] = {}
        if isinstance(residuals_raw, Mapping):
            for car, val in residuals_raw.items():
                if val is not None:
                    residuals[str(car)] = Decimal(str(val))
        elif isinstance(residuals_raw, Sequence) and not isinstance(residuals_raw, (str, bytes)):
            for item in residuals_raw:
                if isinstance(item, Mapping):
                    car = str(item.get("kiln_car_id") or item.get("car_id") or "")
                    val = item.get("mean_abs_residual") or item.get("residual")
                    if car and val is not None:
                        residuals[car] = Decimal(str(val))

        counts_raw = data.get("car_sample_counts") or {}
        counts: dict[str, int] = {}
        if isinstance(counts_raw, Mapping):
            counts = {str(k): int(v) for k, v in counts_raw.items() if v is not None}

        quarantined = data.get("quarantined_cars") or data.get("quarantined") or ()
        if isinstance(quarantined, str):
            quarantined = (quarantined,)
        car_ids = tuple(str(c) for c in (data.get("car_ids") or residuals.keys() or counts.keys()))

        requested = normalize_grouping_mode(str(data.get("grouping") or data.get("requested_mode")
                                              or data.get("processing_mode") or AUTO_GROUPING)) or AUTO_GROUPING
        return cls(
            cycle_key=cycle_key,
            car_ids=car_ids,
            car_sample_counts=counts,
            car_mean_residuals=residuals,
            quarantined_cars=tuple(str(c) for c in quarantined),
            schedule_pressure=dec("schedule_pressure"),
            schedule_urgency=dec("schedule_urgency") or dec("urgency"),
            schedule_deadline_ts=int(data["schedule_deadline_ts"]) if data.get("schedule_deadline_ts") is not None else None,
            now_ts=int(data["now_ts"]) if data.get("now_ts") is not None else None,
            estimated_remaining_samples=int(data.get("estimated_remaining_samples") or 0),
            estimated_throughput_per_sec=dec("estimated_throughput_per_sec") or dec("throughput_per_sec"),
            requested_mode=requested,
            rule_version=str(data.get("rule_version") or "kiln-rule-v1"),
        )


@dataclass(frozen=True)
class CarGroupingDecision:
    """The deterministic trade-off verdict plus its auditable rationale."""

    cycle_key: str
    chosen_mode: str
    requested_mode: str
    reason_code: str
    rationale: str
    schedule_pressure: Decimal
    crosstalk_risk: Decimal
    residual_spread_risk: Decimal
    quarantine_risk: Decimal
    car_count_risk: Decimal
    scores: dict[str, Decimal]
    thresholds: dict[str, Decimal]
    car_ids: tuple[str, ...]
    quarantined_cars: tuple[str, ...]
    rule_version: str
    decided_ts: int

    def to_dict(self) -> dict[str, Any]:
        """Serialize the decision into JSON-compatible primitives."""
        return {
            "cycle_key": self.cycle_key,
            "chosen_mode": self.chosen_mode,
            "requested_mode": self.requested_mode,
            "reason_code": self.reason_code,
            "rationale": self.rationale,
            "schedule_pressure": str(self.schedule_pressure),
            "crosstalk_risk": str(self.crosstalk_risk),
            "residual_spread_risk": str(self.residual_spread_risk),
            "quarantine_risk": str(self.quarantine_risk),
            "car_count_risk": str(self.car_count_risk),
            "scores": {k: str(v) for k, v in self.scores.items()},
            "thresholds": {k: str(v) for k, v in self.thresholds.items()},
            "car_ids": list(self.car_ids),
            "quarantined_cars": list(self.quarantined_cars),
            "rule_version": self.rule_version,
            "decided_ts": self.decided_ts,
        }
