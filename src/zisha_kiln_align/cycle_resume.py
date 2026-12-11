"""Compatibility alias module for crash-safe kiln-cycle resume.

The canonical implementation lives in
:mod:`zisha_kiln_align.kiln_cycle_resume`; this module re-exports its public
surface for callers using the shorter ``cycle_resume`` name.
"""

from .kiln_cycle_resume import (
    CHUNK_BUFFERED_STATUS,
    CYCLE_FINALIZED,
    CYCLE_OPEN,
    CycleChunkResult,
    CycleFinalization,
    KilnCycleCoordinator,
    KilnCycleResumeService,
)

CycleResumeService = KilnCycleResumeService

__all__ = [
    "CHUNK_BUFFERED_STATUS",
    "CYCLE_FINALIZED",
    "CYCLE_OPEN",
    "CycleChunkResult",
    "CycleFinalization",
    "CycleResumeService",
    "KilnCycleCoordinator",
    "KilnCycleResumeService",
]
