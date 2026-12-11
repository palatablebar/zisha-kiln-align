"""Compatibility alias module for :mod:`zisha_kiln_align.kiln_cycle_resume`."""

from .kiln_cycle_resume import (
    CHUNK_BUFFERED_STATUS,
    CYCLE_FINALIZED,
    CYCLE_OPEN,
    CycleChunkResult,
    CycleFinalization,
    KilnCycleCoordinator,
    KilnCycleResumeService,
)

CycleCoordinator = KilnCycleResumeService

__all__ = [
    "CHUNK_BUFFERED_STATUS",
    "CYCLE_FINALIZED",
    "CYCLE_OPEN",
    "CycleChunkResult",
    "CycleCoordinator",
    "CycleFinalization",
    "KilnCycleCoordinator",
    "KilnCycleResumeService",
]
