"""Compatibility alias module for :mod:`zisha_kiln_align.car_grouping_policy`."""

from .car_grouping_policy import *  # noqa: F401,F403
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

__all__ = [
    "AUTO_GROUPING",
    "MIXED_CARS",
    "SEPARATE_CARS",
    "CarGroupingContext",
    "CarGroupingDecision",
    "CarGroupingPolicyConfig",
    "CarGroupingPolicyService",
    "normalize_grouping_mode",
]
