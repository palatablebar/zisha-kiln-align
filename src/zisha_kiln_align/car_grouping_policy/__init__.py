"""Public exports for the mixed-car / separate-car grouping policy."""

from .contracts import (
    AUTO_GROUPING,
    GROUPING_MODE_ALIASES,
    MIXED_CARS,
    SEPARATE_CARS,
    VALID_GROUPING_MODES,
    CarGroupingContext,
    CarGroupingDecision,
    CarGroupingPolicyConfig,
    normalize_grouping_mode,
)
from .service import CarGroupingPolicyService

__all__ = [
    "AUTO_GROUPING",
    "CarGroupingContext",
    "CarGroupingDecision",
    "CarGroupingPolicyConfig",
    "CarGroupingPolicyService",
    "GROUPING_MODE_ALIASES",
    "MIXED_CARS",
    "SEPARATE_CARS",
    "VALID_GROUPING_MODES",
    "normalize_grouping_mode",
]
