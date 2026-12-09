"""Cancel readback entry point.

The transactional implementation lives with the handoff/claim store in
:mod:`service.domain.handoffs` and the pure interval policy in
:mod:`service.domain.readback`. This module provides a stable import surface
for callers and tests that name the feature after the requirement.
"""

from .handoffs import (
    readback,
    cancel_readback,
    readback_handoff,
    readback_window,
    effective_segments,
    occupied,
    materialize_cancel_readback,
    backfill_cancel_readback,
)
from .readback import (
    USED,
    RELEASED,
    BOOKED,
    split_claim,
    clip_interval,
    union_intervals,
    free_gaps,
    account,
)

__all__ = [
    "readback", "cancel_readback", "readback_handoff", "readback_window",
    "effective_segments", "occupied", "materialize_cancel_readback",
    "backfill_cancel_readback", "USED", "RELEASED", "BOOKED",
    "split_claim", "clip_interval", "union_intervals", "free_gaps", "account",
]
