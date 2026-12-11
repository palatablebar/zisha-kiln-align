"""Unit tests for the deterministic mixed-car / separate-car grouping policy."""

from __future__ import annotations

import json
import unittest
from decimal import Decimal

from zisha_kiln_align.car_grouping_policy import (
    MIXED_CARS,
    SEPARATE_CARS,
    CarGroupingContext,
    CarGroupingPolicyConfig,
    CarGroupingPolicyService,
    normalize_grouping_mode,
)


class TestCarGroupingPolicy(unittest.TestCase):
    """Verify the schedule-vs-crosstalk trade-off rule and auditable reasons."""

    def setUp(self) -> None:
        self.svc = CarGroupingPolicyService(CarGroupingPolicyConfig())

    def test_healthy_fleet_without_pressure_defaults_to_mixed(self) -> None:
        ctx = CarGroupingContext(
            cycle_key="yao-1",
            car_ids=("car-01", "car-02", "car-03", "car-04"),
            car_mean_residuals={
                "car-01": Decimal("0.18"), "car-02": Decimal("0.20"),
                "car-03": Decimal("0.19"), "car-04": Decimal("0.21"),
            },
        )
        decision = self.svc.decide(ctx, decided_ts=1700000000)
        self.assertEqual(decision.chosen_mode, MIXED_CARS)
        self.assertEqual(decision.reason_code, "mixed_low_crosstalk")
        self.assertLess(decision.crosstalk_risk, Decimal("0.600000000000"))
        self.assertIn("混车", decision.rationale)
        self.assertIn("yao-1", decision.rationale)

    def test_high_schedule_pressure_forces_mixed_with_reason(self) -> None:
        ctx = CarGroupingContext(
            cycle_key="yao-sched",
            car_ids=("car-01", "car-02"),
            car_mean_residuals={"car-01": Decimal("0.2"), "car-02": Decimal("0.25")},
            schedule_urgency=Decimal("0.95"),
        )
        decision = self.svc.decide(ctx)
        self.assertEqual(decision.chosen_mode, MIXED_CARS)
        self.assertEqual(decision.reason_code, "mixed_schedule_pressure")
        self.assertGreaterEqual(decision.schedule_pressure, Decimal("0.700000000000"))
        self.assertIn("排产", decision.rationale)

    def test_deadline_math_raises_schedule_pressure(self) -> None:
        ctx = CarGroupingContext(
            cycle_key="yao-deadline",
            car_ids=("car-01",),
            schedule_deadline_ts=1000,
            now_ts=0,
            estimated_remaining_samples=1000,
            estimated_throughput_per_sec=Decimal("10"),
        )
        pressure = self.svc.compute_schedule_pressure(ctx)
        # work seconds = 100; slack = 1000 -> pressure = 100/110 ~= 0.09, low
        self.assertLess(pressure, Decimal("0.5"))

        urgent = CarGroupingContext(
            cycle_key="yao-deadline2",
            car_ids=("car-01",),
            schedule_deadline_ts=10,
            now_ts=0,
            estimated_remaining_samples=1000,
            estimated_throughput_per_sec=Decimal("10"),
        )
        self.assertGreaterEqual(self.svc.compute_schedule_pressure(urgent), Decimal("0.7"))

        overdue = CarGroupingContext(cycle_key="late", car_ids=("c",), schedule_deadline_ts=1, now_ts=2)
        self.assertEqual(self.svc.compute_schedule_pressure(overdue), Decimal("1.000000000000"))

    def test_high_crosstalk_dispersion_without_pressure_picks_separate(self) -> None:
        ctx = CarGroupingContext(
            cycle_key="yao-x",
            car_ids=("car-a", "car-b", "car-c", "car-d"),
            car_mean_residuals={
                "car-a": Decimal("0.10"), "car-b": Decimal("0.20"),
                "car-c": Decimal("3.10"), "car-d": Decimal("3.40"),
            },
            schedule_pressure=Decimal("0.10"),
        )
        decision = self.svc.decide(ctx)
        self.assertEqual(decision.chosen_mode, SEPARATE_CARS)
        self.assertEqual(decision.reason_code, "separate_crosstalk_risk")
        self.assertGreaterEqual(decision.crosstalk_risk, Decimal("0.600000000000"))
        self.assertIn("分车", decision.rationale)

    def test_quarantined_car_triggers_separate_isolation(self) -> None:
        ctx = CarGroupingContext(
            cycle_key="yao-q",
            car_ids=("car-01", "car-02", "car-99"),
            car_mean_residuals={
                "car-01": Decimal("0.18"), "car-02": Decimal("0.20"), "car-99": Decimal("6.50"),
            },
            quarantined_cars=("car-99",),
            schedule_pressure=Decimal("0.2"),
        )
        decision = self.svc.decide(ctx)
        self.assertEqual(decision.chosen_mode, SEPARATE_CARS)
        self.assertEqual(decision.reason_code, "separate_quarantine_isolation")
        self.assertIn("car-99", decision.rationale)

    def test_explicit_modes_override_scoring_and_are_audited(self) -> None:
        mixed = self.svc.decide(
            CarGroupingContext(cycle_key="m", car_ids=("a", "b"), requested_mode=MIXED_CARS)
        )
        self.assertEqual(mixed.chosen_mode, MIXED_CARS)
        self.assertEqual(mixed.reason_code, "explicit_mixed_override")

        separate = self.svc.decide(
            CarGroupingContext(
                cycle_key="s", car_ids=("a", "b"), schedule_urgency=Decimal("0.99"),
                requested_mode=SEPARATE_CARS,
            )
        )
        self.assertEqual(separate.chosen_mode, SEPARATE_CARS)
        self.assertEqual(separate.reason_code, "explicit_separate_override")

    def test_mode_aliases_accept_chinese_and_wire_names(self) -> None:
        self.assertEqual(normalize_grouping_mode("混车"), MIXED_CARS)
        self.assertEqual(normalize_grouping_mode("分车"), SEPARATE_CARS)
        self.assertEqual(normalize_grouping_mode("by_car"), SEPARATE_CARS)
        self.assertEqual(normalize_grouping_mode("Mixed"), MIXED_CARS)
        self.assertEqual(normalize_grouping_mode("auto"), "auto")
        self.assertIsNone(normalize_grouping_mode(""))
        self.assertIsNone(normalize_grouping_mode(None))

    def test_context_from_dict_accepts_metric_mapping_and_lists(self) -> None:
        ctx = CarGroupingContext.from_dict(
            "cycle-dict",
            {
                "grouping": "auto",
                "schedule_urgency": "0.4",
                "car_mean_residuals": [
                    {"kiln_car_id": "car-01", "mean_abs_residual": "0.2"},
                    {"kiln_car_id": "car-02", "mean_abs_residual": "0.3"},
                ],
                "quarantined_cars": ["car-02"],
            },
        )
        self.assertEqual(ctx.cycle_key, "cycle-dict")
        self.assertEqual(ctx.car_mean_residuals["car-01"], Decimal("0.2"))
        self.assertEqual(ctx.quarantined_cars, ("car-02",))
        decision = self.svc.decide(ctx)
        # One quarantined car out of two floors risk above threshold -> separate.
        self.assertEqual(decision.chosen_mode, SEPARATE_CARS)

    def test_decision_dict_is_json_serializable(self) -> None:
        decision = self.svc.decide(
            CarGroupingContext(
                cycle_key="json", car_ids=("a",), schedule_pressure=Decimal("0.8"),
            )
        )
        encoded = json.dumps(decision.to_dict(), ensure_ascii=False)
        parsed = json.loads(encoded)
        self.assertEqual(parsed["chosen_mode"], MIXED_CARS)
        self.assertTrue(parsed["rationale"])
        self.assertIn("schedule_pressure", parsed["scores"])
        self.assertEqual(Decimal(parsed["thresholds"]["crosstalk_risk_threshold"]), Decimal("0.60"))


if __name__ == "__main__":
    unittest.main()
