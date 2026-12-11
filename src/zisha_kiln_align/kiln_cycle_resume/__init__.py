"""Public exports for kiln_cycle_resume (crash-safe whole-kiln accumulation)."""

from .contracts import (
    CHUNK_BUFFERED_STATUS,
    CYCLE_FINALIZED,
    CYCLE_OPEN,
    CycleChunkResult,
    CycleFinalization,
)
from .service import KilnCycleResumeService

#: Convenience alias matching coordinator-style naming used by orchestrators.
KilnCycleCoordinator = KilnCycleResumeService

__all__ = [
    "CHUNK_BUFFERED_STATUS",
    "CYCLE_FINALIZED",
    "CYCLE_OPEN",
    "CycleChunkResult",
    "CycleFinalization",
    "KilnCycleCoordinator",
    "KilnCycleResumeService",
]
