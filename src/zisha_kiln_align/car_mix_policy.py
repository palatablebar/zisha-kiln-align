"""Compatibility alias module for the car grouping (mixed vs separate) policy.

The canonical implementation lives in
:mod:`zisha_kiln_align.car_grouping_policy`; this module re-exports its public
surface so integrations written against the shorter ``car_mix_policy`` name
keep working.
"""

from .car_grouping_policy import (
    AUTO_GROUPING,
    GROUPING_MODE_ALIASES,
    MIXED_CARS,
    SEPARATE_CARS,
    VALID_GROUPING_MODES,
    CarGroupingContext,
    CarGroupingDecision,
    CarGroupingPolicyConfig,
    CarGroupingPolicyService,
    normalize_grouping_mode,
)

CarMixPolicyService = CarGroupingPolicyService
CarMixDecision = CarGroupingDecision

__all__ = [
    "AUTO_GROUPING",
    "CarGroupingContext",
    "CarGroupingDecision",
    "CarGroupingPolicyConfig",
    "CarGroupingPolicyService",
    "CarMixDecision",
    "CarMixPolicyService",
    "GROUPING_MODE_ALIASES",
    "MIXED_CARS",
    "SEPARATE_CARS",
    "VALID_GROUPING_MODES",
    "normalize_grouping_mode",
]
