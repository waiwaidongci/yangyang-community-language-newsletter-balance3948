"""Cancellation readback policy and disjoint interval accounting.

A reviewed order books half-open resource intervals ``[start_at, end_at)``.
When the order is cancelled *after* its service window has started, the elapsed
prefix is business-actually-used: it must stay visible in occupancy readback
and must keep blocking later plans. The unstarted suffix is an empty gap that
operations may schedule again. The service decides the split from the business
consequence of the cancellation timestamp; the rule is deterministic so retries
and concurrent readers always observe the same partition.

The module is intentionally database-free: the same split/accounting helpers are
used by the transactional handoff store and by the readback queries.
"""

from . import feeds

USED = "used"
RELEASED = "released"
BOOKED = "booked"

#: Readback kinds surfaced to operators and auditors.
KINDS = (BOOKED, USED, RELEASED)


def split_claim(start_at, end_at, cancel_at):
    """Partition one original claim at the cancellation instant.

    Returns ``(used, released)`` where each side is either a
    ``(start, end)`` half-open tuple or ``None`` when that side is empty:

    * ``cancel_at <= start_at``: nothing started — the whole claim is released;
    * ``start_at < cancel_at < end_at``: the elapsed prefix is retained as used
      and the remaining suffix is released;
    * ``cancel_at >= end_at``: the whole window elapsed — the full claim stays
      as used and nothing is released.

    Boundaries follow the project convention that intervals include their
    start and exclude their end, so a suffix beginning exactly at ``cancel_at``
    does not overlap the retained prefix.
    """
    if type(start_at) is not int or type(end_at) is not int or start_at >= end_at:
        raise ValueError("Claim interval must be a nonempty integer interval")
    if type(cancel_at) is not int:
        raise ValueError("cancel_at must be an integer Unix timestamp")
    cutoff = min(end_at, max(start_at, cancel_at))
    used = (start_at, cutoff) if cutoff > start_at else None
    released = (cutoff, end_at) if end_at > cutoff else None
    return used, released


def clip_interval(start_at, end_at, low, high):
    """Intersect a half-open interval with ``[low, high)``; ``None`` if empty."""
    if low is not None:
        start_at = max(start_at, low)
    if high is not None:
        end_at = min(end_at, high)
    return (start_at, end_at) if start_at < end_at else None


def union_intervals(intervals):
    """Return the sorted disjoint union of half-open intervals.

    Overlapping or touching intervals are merged, so summing the resulting
    lengths counts every occupied second exactly once.
    """
    ordered = sorted((int(start), int(end)) for start, end in intervals if start < end)
    merged = []
    for start, end in ordered:
        if not merged or start > merged[-1][1]:
            merged.append([start, end])
        elif end > merged[-1][1]:
            merged[-1][1] = end
    return [(start, end) for start, end in merged]


def free_gaps(occupied, low, high):
    """Complement of a disjoint occupied union inside ``[low, high)``."""
    gaps = []
    cursor = low
    for start, end in union_intervals(occupied):
        if start > cursor:
            gaps.append((cursor, min(start, high)))
        cursor = max(cursor, end)
    if cursor < high:
        gaps.append((cursor, high))
    return [(start, end) for start, end in gaps if start < end]


def as_interval(value):
    """Normalize a mapping/sequence carrying start_at/end_at into a tuple."""
    if isinstance(value, dict):
        return value["start_at"], value["end_at"]
    return value[0], value[1]


def account(segments, start_at, end_at):
    """Reconcile raw readback segments against one queried window.

    ``segments`` is an iterable of mappings with ``subject``/``start_at``/
    ``end_at`` keys (the raw, provenance-bearing rows) or ``(subject, start,
    end)`` tuples. The result groups the clipped, merged occupancy and the
    complementary free gaps per subject and reports second totals that always
    reconcile to the window length.
    """
    window_length = end_at - start_at
    grouped = {}
    for segment in segments:
        if isinstance(segment, dict):
            subject = segment["subject"]
            raw_start, raw_end = segment["start_at"], segment["end_at"]
        else:
            subject, raw_start, raw_end = segment
        clipped = clip_interval(raw_start, raw_end, start_at, end_at)
        if clipped is not None:
            grouped.setdefault(subject, []).append(clipped)
    by_subject = {}
    for subject, intervals in sorted(grouped.items()):
        occupied = union_intervals(intervals)
        gaps = free_gaps(occupied, start_at, end_at)
        busy_seconds = sum(end - start for start, end in occupied)
        free_seconds = sum(end - start for start, end in gaps)
        if busy_seconds + free_seconds != window_length:
            # The half-open algebra above always reconciles; keep the invariant
            # explicit rather than silently double-counting or dropping time.
            raise RuntimeError("Readback partition failed to reconcile the window")
        by_subject[subject] = {
            "subject": subject,
            "occupied": [{"start_at": start, "end_at": end} for start, end in occupied],
            "gaps": [{"start_at": start, "end_at": end} for start, end in gaps],
            "busy_seconds": busy_seconds,
            "free_seconds": free_seconds,
        }
    return {"start_at": start_at, "end_at": end_at, "window_seconds": window_length,
            "by_subject": by_subject}


def interval_payload(start, end, kind, **extra):
    payload = {"start_at": start, "end_at": end, "kind": kind}
    payload.update(extra)
    return payload


def validate_window(data, need=("start_at", "end_at"), may=("subject",)):
    """Shared strict input validation for windowed readback queries."""
    feeds.fields(data, need, may)
    start, end = feeds.interval(data)
    subject = feeds.token(data["subject"], "subject") if "subject" in data else None
    return start, end, subject
