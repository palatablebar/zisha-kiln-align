"""Deterministic mixed-car vs separate-car grouping trade-off policy.

The policy balances two operational axes:

* **Schedule pressure** — how urgently the cycle must be folded and booked.
  Mixed-car processing performs a single canonical reduction over all cars and
  is the fastest path to the production schedule.
* **Crosstalk risk** — how much the cars' residual behaviour diverges (robust
  dispersion of per-car mean residuals plus warp-gate quarantines and car
  count). Separate-car folding isolates per-car shards, reducing cross-car
  crosstalk and enabling exact per-car retraction.

Every verdict carries a stable ``reason_code`` and a human-readable
``rationale``; the pipeline persists the verdict in the WAL ledger so the
trade-off is auditable ("账上查得到理由").
"""

from __future__ import annotations

import time
from decimal import ROUND_HALF_EVEN, Decimal, localcontext
from typing import Sequence

from .contracts import (
    AUTO_GROUPING,
    MIXED_CARS,
    REASON_EXPLICIT_MIXED,
    REASON_EXPLICIT_SEPARATE,
    REASON_MIXED_BALANCED_DEFAULT,
    REASON_MIXED_LOW_CROSSTALK,
    REASON_MIXED_SCHEDULE_PRESSURE,
    REASON_SEPARATE_CROSSTALK_RISK,
    REASON_SEPARATE_QUARANTINE,
    SEPARATE_CARS,
    CarGroupingContext,
    CarGroupingDecision,
    CarGroupingPolicyConfig,
    clamp_unit,
)


class CarGroupingPolicyService:
    """Score schedule pressure vs crosstalk risk and choose a grouping mode."""

    def __init__(self, config: CarGroupingPolicyConfig | None = None) -> None:
        self._config = config or CarGroupingPolicyConfig()

    @property
    def config(self) -> CarGroupingPolicyConfig:
        return self._config

    def _quantize(self, value: Decimal) -> Decimal:
        with localcontext() as ctx:
            ctx.prec = self._config.decimal_prec
            ctx.rounding = ROUND_HALF_EVEN
            out = value.quantize(self._config.quantize_scale)
            return Decimal("0.000000000000") if out == 0 else out

    @staticmethod
    def _fixed(value: Decimal) -> str:
        """Render a quantized Decimal on the fixed 1e-12 grid (no exponent)."""
        return format(value, "f")

    def _median(self, values: Sequence[Decimal]) -> Decimal:
        ordered = sorted(values)
        n = len(ordered)
        mid = n // 2
        if n % 2 == 1:
            return ordered[mid]
        with localcontext() as ctx:
            ctx.prec = self._config.decimal_prec
            ctx.rounding = ROUND_HALF_EVEN
            return (ordered[mid - 1] + ordered[mid]) / Decimal("2")

    def compute_schedule_pressure(self, ctx: CarGroupingContext) -> Decimal:
        """Derive a deterministic 0..1 schedule-pressure score."""
        explicit = ctx.schedule_pressure if ctx.schedule_pressure is not None else ctx.schedule_urgency
        if explicit is not None:
            return self._quantize(clamp_unit(explicit))

        if ctx.schedule_deadline_ts is not None:
            now = int(ctx.now_ts if ctx.now_ts is not None else time.time())
            slack = int(ctx.schedule_deadline_ts) - now
            if slack <= 0:
                return Decimal("1.000000000000")
            work_seconds = Decimal("0")
            if ctx.estimated_remaining_samples > 0 and ctx.estimated_throughput_per_sec and ctx.estimated_throughput_per_sec > 0:
                work_seconds = Decimal(ctx.estimated_remaining_samples) / ctx.estimated_throughput_per_sec
            with localcontext() as cctx:
                cctx.prec = self._config.decimal_prec
                cctx.rounding = ROUND_HALF_EVEN
                slack_d = Decimal(slack)
                pressure = work_seconds / (work_seconds + slack_d) if work_seconds > 0 else self._config.schedule_baseline_pressure
            return self._quantize(clamp_unit(pressure))

        return self._quantize(self._config.schedule_baseline_pressure)

    def compute_crosstalk_scores(
        self, ctx: CarGroupingContext
    ) -> tuple[Decimal, Decimal, Decimal, Decimal]:
        """Return ``(risk, residual_spread_risk, quarantine_risk, car_count_risk)``."""
        cars = ctx.car_ids or tuple(sorted(ctx.car_mean_residuals.keys()))
        n_cars = max(1, len(cars))

        residuals = [
            ctx.car_mean_residuals[car]
            for car in cars
            if car in ctx.car_mean_residuals and ctx.car_mean_residuals[car] is not None
        ]
        spread_risk = Decimal("0")
        if len(residuals) >= 2:
            med = self._median(residuals)
            abs_devs = [abs(r - med) for r in residuals]
            mad = self._median(abs_devs)
            with localcontext() as cctx:
                cctx.prec = self._config.decimal_prec
                cctx.rounding = ROUND_HALF_EVEN
                robust_spread = mad * Decimal("1.4826")
                # A constant-ish fleet has no crosstalk dispersion.
                spread_risk = clamp_unit(robust_spread / self._config.crosstalk_spread_scale)
        spread_risk = self._quantize(spread_risk)

        quarantined = tuple(c for c in ctx.quarantined_cars if c in set(cars) or not cars)
        quarantine_fraction = Decimal(len(quarantined)) / Decimal(n_cars)
        quarantine_risk = self._quantize(clamp_unit(quarantine_fraction * Decimal("2")))

        count_risk = self._quantize(clamp_unit(Decimal(max(0, len(cars) - 1)) / Decimal("6")))

        with localcontext() as cctx:
            cctx.prec = self._config.decimal_prec
            cctx.rounding = ROUND_HALF_EVEN
            # Robust residual dispersion is the dominant crosstalk axis;
            # quarantine evidence and fleet size are supporting signals.
            risk = (
                Decimal("0.65") * spread_risk
                + Decimal("0.25") * quarantine_risk
                + Decimal("0.10") * count_risk
            )
            if quarantined:
                # A quarantined car already proves cross-car behavioural divergence;
                # never let robust-MAD smoothing hide that signal.
                risk = max(risk, self._config.quarantine_risk_floor)
            risk = clamp_unit(risk)
        return self._quantize(risk), spread_risk, quarantine_risk, count_risk

    def decide(
        self,
        context: CarGroupingContext,
        *,
        decided_ts: int | None = None,
    ) -> CarGroupingDecision:
        """Apply the deterministic trade-off rule and build an auditable verdict."""
        schedule_pressure = self.compute_schedule_pressure(context)
        risk, spread_risk, quarantine_risk, count_risk = self.compute_crosstalk_scores(context)
        cars = context.car_ids or tuple(sorted(context.car_mean_residuals.keys()))
        ts = int(decided_ts if decided_ts is not None else (context.now_ts or time.time()))

        sched_th = self._config.schedule_pressure_threshold
        cross_th = self._config.crosstalk_risk_threshold
        requested = context.requested_mode if context.requested_mode in (MIXED_CARS, SEPARATE_CARS, AUTO_GROUPING) else AUTO_GROUPING

        if requested == MIXED_CARS:
            chosen, reason_code = MIXED_CARS, REASON_EXPLICIT_MIXED
        elif requested == SEPARATE_CARS:
            chosen, reason_code = SEPARATE_CARS, REASON_EXPLICIT_SEPARATE
        elif context.quarantined_cars and risk >= cross_th:
            chosen, reason_code = SEPARATE_CARS, REASON_SEPARATE_QUARANTINE
        elif risk >= cross_th and schedule_pressure < sched_th:
            chosen, reason_code = SEPARATE_CARS, REASON_SEPARATE_CROSSTALK_RISK
        elif schedule_pressure >= sched_th:
            chosen, reason_code = MIXED_CARS, REASON_MIXED_SCHEDULE_PRESSURE
        elif risk < cross_th:
            chosen, reason_code = MIXED_CARS, REASON_MIXED_LOW_CROSSTALK
        else:
            # Middle band: the production schedule is the tie-breaker; mixed
            # processing keeps the kiln on the delivery plan.
            chosen, reason_code = MIXED_CARS, REASON_MIXED_BALANCED_DEFAULT

        mode_cn = "混车合并处理" if chosen == MIXED_CARS else "分车独立折减"
        fp = self._fixed
        if reason_code == REASON_EXPLICIT_MIXED:
            why = "调用方显式指定混车策略"
        elif reason_code == REASON_EXPLICIT_SEPARATE:
            why = "调用方显式指定分车策略"
        elif reason_code == REASON_SEPARATE_QUARANTINE:
            why = (
                f"存在隔离车辆 {list(context.quarantined_cars)}，串扰风险 {fp(risk)} "
                f"达到阈值 {fp(cross_th)}"
            )
        elif reason_code == REASON_SEPARATE_CROSSTALK_RISK:
            why = (
                f"车间残差离散串扰风险 {fp(risk)} ≥ 阈值 {fp(cross_th)}，"
                f"且排产压力 {fp(schedule_pressure)} < 阈值 {fp(sched_th)}"
            )
        elif reason_code == REASON_MIXED_SCHEDULE_PRESSURE:
            why = (
                f"排产压力 {fp(schedule_pressure)} ≥ 阈值 {fp(sched_th)}，"
                f"混车单次折减可优先赶上排产（串扰风险 {fp(risk)}）"
            )
        elif reason_code == REASON_MIXED_LOW_CROSSTALK:
            why = f"串扰风险 {fp(risk)} < 阈值 {fp(cross_th)}，车辆行为一致，混车处理效率最高"
        else:
            why = (
                f"排产压力 {fp(schedule_pressure)} 与串扰风险 {fp(risk)} 处于中间区间，"
                "按排产优先取混车"
            )

        rationale = (
            f"窑次 {context.cycle_key} 取舍：{mode_cn}（{chosen}）。{why}；"
            f"分项得分 残差离散={fp(spread_risk)} 隔离={fp(quarantine_risk)} "
            f"车辆数={fp(count_risk)}，规则版本 {self._config.rule_version}，判定时间 {ts}。"
        )

        return CarGroupingDecision(
            cycle_key=context.cycle_key,
            chosen_mode=chosen,
            requested_mode=requested,
            reason_code=reason_code,
            rationale=rationale,
            schedule_pressure=schedule_pressure,
            crosstalk_risk=risk,
            residual_spread_risk=spread_risk,
            quarantine_risk=quarantine_risk,
            car_count_risk=count_risk,
            scores={
                "schedule_pressure": schedule_pressure,
                "crosstalk_risk": risk,
                "residual_spread_risk": spread_risk,
                "quarantine_risk": quarantine_risk,
                "car_count_risk": count_risk,
            },
            thresholds={
                "schedule_pressure_threshold": sched_th,
                "crosstalk_risk_threshold": cross_th,
            },
            car_ids=tuple(cars),
            quarantined_cars=tuple(context.quarantined_cars),
            rule_version=self._config.rule_version,
            decided_ts=ts,
        )
