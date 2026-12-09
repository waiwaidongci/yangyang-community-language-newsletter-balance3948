"""Turn one live recommendation into a reviewed handoff, booking its claim atomically."""
import json

from ..codec import encode
from ..errors import ServiceError
from . import feeds, planning
from . import readback as rb_policy


STATES = {"review": {"approve": "approved", "reject": "declined", "cancel": "cancelled"},
          "approved": {"complete": "completed", "cancel": "cancelled"},
          "declined": {}, "cancelled": {}, "completed": {}}


def configure(db):
    db.execute("""
        CREATE TABLE IF NOT EXISTS work_handoffs (
            id TEXT PRIMARY KEY, plan_id TEXT NOT NULL REFERENCES business_plans(plan_id), option_id TEXT NOT NULL,
            opened_by TEXT NOT NULL, touched_at INTEGER NOT NULL, state TEXT NOT NULL, sequence INTEGER NOT NULL,
            UNIQUE(plan_id, option_id)
        )
    """)
    db.execute("""
        CREATE TABLE IF NOT EXISTS work_transitions (
            handoff TEXT NOT NULL REFERENCES work_handoffs(id), sequence INTEGER NOT NULL, action TEXT NOT NULL,
            actor TEXT NOT NULL, at INTEGER NOT NULL, note TEXT NOT NULL, to_state TEXT NOT NULL,
            PRIMARY KEY(handoff, sequence)
        )
    """)
    db.execute("""
        CREATE TABLE IF NOT EXISTS work_claims (
            handoff TEXT NOT NULL REFERENCES work_handoffs(id), subject TEXT NOT NULL, start_at INTEGER NOT NULL,
            end_at INTEGER NOT NULL, PRIMARY KEY(handoff, subject, start_at), CHECK(start_at < end_at)
        )
    """)
    # Cancellation readback: the elapsed prefix of an order cancelled after its
    # window started. The original work_claims rows are never rewritten, so the
    # original approval stays queryable by the original handoff identifier; this
    # table only carries the part that must remain occupied.
    db.execute("""
        CREATE TABLE IF NOT EXISTS work_cancel_readback (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            handoff TEXT NOT NULL REFERENCES work_handoffs(id),
            subject TEXT NOT NULL,
            claim_start_at INTEGER NOT NULL,
            claim_end_at INTEGER NOT NULL,
            start_at INTEGER NOT NULL,
            end_at INTEGER NOT NULL,
            cancel_sequence INTEGER NOT NULL,
            cancel_at INTEGER NOT NULL,
            created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
            UNIQUE(handoff, subject, claim_start_at),
            CHECK(start_at < end_at),
            CHECK(claim_start_at <= start_at AND end_at <= claim_end_at)
        )
    """)
    db.execute("CREATE INDEX IF NOT EXISTS work_claims_slot ON work_claims(subject, start_at, end_at)")
    db.execute("CREATE INDEX IF NOT EXISTS work_readback_slot ON work_cancel_readback(subject, start_at, end_at)")
    db.execute("CREATE INDEX IF NOT EXISTS work_readback_handoff ON work_cancel_readback(handoff)")
    backfill_cancel_readback(db)


def backfill_cancel_readback(db):
    """Repair readback rows for orders cancelled before this feature existed.

    The cancel transition records the cancellation instant, which is exactly the
    split point the current policy uses. The pass is idempotent: orders that
    already have readback rows are skipped.
    """
    cancelled = db.execute("""
        SELECT h.id AS handoff, t.sequence AS cancel_sequence, t.at AS cancel_at
        FROM work_handoffs h
        JOIN work_transitions t ON t.handoff = h.id AND t.action = 'cancel'
        WHERE h.state = 'cancelled'
          AND NOT EXISTS (SELECT 1 FROM work_cancel_readback r WHERE r.handoff = h.id)
    """).fetchall()
    for order in cancelled:
        claims = db.execute(
            "SELECT subject, start_at, end_at FROM work_claims WHERE handoff=? ORDER BY subject, start_at",
            (order["handoff"],)).fetchall()
        for claim in claims:
            used, _released = rb_policy.split_claim(
                claim["start_at"], claim["end_at"], order["cancel_at"])
            if used is None:
                continue
            db.execute("""
                INSERT OR IGNORE INTO work_cancel_readback
                    (handoff, subject, claim_start_at, claim_end_at, start_at, end_at,
                     cancel_sequence, cancel_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """, (order["handoff"], claim["subject"], claim["start_at"], claim["end_at"],
                  used[0], used[1], order["cancel_sequence"], order["cancel_at"]))


def _occupied_sql():
    return """
        SELECT c.subject, c.start_at, c.end_at FROM work_claims c JOIN work_handoffs h ON c.handoff=h.id
        WHERE h.state IN ('approved', 'completed') AND c.start_at<? AND c.end_at>?
          AND (? IS NULL OR h.id<>?)
        UNION ALL
        SELECT r.subject, r.start_at, r.end_at FROM work_cancel_readback r
        JOIN work_handoffs h ON r.handoff=h.id
        WHERE h.state='cancelled' AND r.start_at<? AND r.end_at>?
          AND (? IS NULL OR r.handoff<>?)
        ORDER BY subject, start_at, end_at
    """


def occupied(db, start, end, except_id=None):
    """Effective occupancy overlapping ``[start, end)``.

    Active orders contribute their full original claims; cancelled orders
    contribute only the retained used prefix from the cancellation readback.
    The two populations are disjoint by handoff state, so a segment is never
    counted twice and an elapsed segment is never dropped.
    """
    rows = db.execute(_occupied_sql(),
                      (end, start, except_id, except_id,
                       end, start, except_id, except_id))
    return [dict(row) for row in rows]


def effective_segments(db, start=None, end=None, subject=None, except_id=None):
    """Provenance-bearing effective segments overlapping ``[start, end)``."""
    clauses, params = [], []
    if end is not None:  # segment starts before the query window ends
        clauses.append("seg.start_at < ?")
        params.append(end)
    if start is not None:  # segment ends after the query window starts
        clauses.append("seg.end_at > ?")
        params.append(start)
    if subject is not None:
        clauses.append("seg.subject = ?")
        params.append(subject)
    where = (" WHERE " + " AND ".join(clauses)) if clauses else ""
    excluded = " AND (? IS NULL OR seg.handoff<>?)" if except_id is not None else ""
    if except_id is not None:
        params.extend([except_id, except_id])
    sql = f"""
        SELECT seg.subject, seg.start_at, seg.end_at, seg.handoff, seg.kind, h.state
        FROM (
            SELECT c.subject, c.start_at, c.end_at, c.handoff,
                   CASE WHEN h.state='completed' THEN 'completed' ELSE 'booked' END AS kind
            FROM work_claims c JOIN work_handoffs h ON c.handoff=h.id
            WHERE h.state IN ('approved', 'completed')
            UNION ALL
            SELECT r.subject, r.start_at, r.end_at, r.handoff, 'used' AS kind
            FROM work_cancel_readback r JOIN work_handoffs h ON r.handoff=h.id
            WHERE h.state='cancelled'
        ) seg JOIN work_handoffs h ON seg.handoff=h.id
        {where}{excluded}
        ORDER BY seg.subject, seg.start_at, seg.end_at, seg.handoff
    """
    return [dict(row) for row in db.execute(sql, params)]


def get(db, identity):
    row = db.execute("SELECT * FROM work_handoffs WHERE id=?", (identity,)).fetchone()
    if not row:
        raise ServiceError(404, "handoff_unknown", "No handoff with this identifier")
    return row


def present(db, row):
    plan = planning.get(db, row["plan_id"])
    return dict(row) | {"version": plan["version"], "feed": plan["feed"],
                        "option": planning.selected(plan, row["option_id"]),
                        "readback": readback_handoff(db, row)}


def open_review(db, data):
    feeds.fields(data, ("handoff", "plan_id", "option_id", "actor", "at"))
    identity = feeds.token(data["handoff"], "handoff")
    actor = feeds.token(data["actor"], "actor")
    at = feeds.timestamp(data["at"], "at")
    plan = planning.get(db, feeds.token(data["plan_id"], "plan_id"))
    option = planning.selected(plan, data["option_id"])
    if not plan["known_at"] <= at <= plan["start_at"]:
        raise ValueError("Open review between planning and the start of the service window")
    before = db.execute("SELECT * FROM work_handoffs WHERE id=?", (identity,)).fetchone()
    if before:
        initial = db.execute("SELECT * FROM work_transitions WHERE handoff=? AND sequence=1", (identity,)).fetchone()
        if (before["plan_id"], before["option_id"], before["opened_by"], initial["at"]) != (
                plan["plan_id"], option["id"], actor, at):
            raise ServiceError(409, "handoff_conflict", "Handoff identifier already names a different review")
        return present(db, before)
    db.execute("INSERT INTO work_handoffs VALUES (?, ?, ?, ?, ?, 'review', 1)",
               (identity, plan["plan_id"], option["id"], actor, at))
    db.execute("INSERT INTO work_transitions VALUES (?, 1, 'open', ?, ?, '', 'review')", (identity, actor, at))
    return present(db, get(db, identity))


def transition(db, data, rules):
    feeds.fields(data, ("handoff", "expected_sequence", "action", "actor", "at", "note"))
    identity = feeds.token(data["handoff"], "handoff")
    actor = feeds.token(data["actor"], "actor")
    action = feeds.token(data["action"], "action")
    sequence = feeds.number(data["expected_sequence"], "expected_sequence", 1, 2**62)
    at = feeds.timestamp(data["at"], "at")
    note = feeds.text(data["note"], "note", 200)
    current = get(db, identity)
    if current["sequence"] != sequence:
        prior = db.execute("SELECT * FROM work_transitions WHERE handoff=? AND sequence=?", (identity, sequence + 1)).fetchone()
        if prior and (prior["actor"], prior["action"], prior["at"], prior["note"]) == (actor, action, at, note):
            return present(db, current)
        raise ServiceError(409, "handoff_moved", "Review the most recent handoff transition")
    following = STATES[current["state"]].get(action)
    if not following:
        raise ServiceError(409, "transition_denied", "Action is unavailable from the current handoff state")
    if at < current["touched_at"]:
        raise ServiceError(409, "clock_conflict", "Handoff action predates the current handoff state")
    plan = planning.get(db, current["plan_id"])
    if action == "approve":
        if actor == current["opened_by"]:
            raise ServiceError(422, "second_review_required", "Approval must be performed by another operator")
        booked = occupied(db, plan["start_at"], plan["end_at"], identity)
        validity, confirmed = planning.recheck(db, plan, current["option_id"], at, rules, booked)
        if validity != "current":
            raise ServiceError(409, validity, "This recommendation needs to be refreshed before approval")
        db.executemany("INSERT INTO work_claims VALUES (?, ?, ?, ?)", [(identity, claim["subject"], claim["start_at"],
                      claim["end_at"]) for claim in confirmed["claims"]])
    if action == "complete" and at < plan["start_at"]:
        raise ServiceError(409, "completion_early", "Completion cannot predate the service window")
    next_sequence = sequence + 1
    db.execute("UPDATE work_handoffs SET state=?, sequence=?, touched_at=? WHERE id=?", (following, next_sequence, at, identity))
    db.execute("INSERT INTO work_transitions VALUES (?, ?, ?, ?, ?, ?, ?)",
               (identity, next_sequence, action, actor, at, note, following))
    if action == "cancel":
        materialize_cancel_readback(db, identity, at, next_sequence)
    return present(db, get(db, identity))


def materialize_cancel_readback(db, handoff, cancel_at, cancel_sequence):
    """Persist the retained used prefix of every original claim at cancellation.

    Append-only and idempotent: the state machine only permits one cancel
    transition per order, and the unique key plus ``INSERT OR IGNORE`` make a
    retried or racing cancellation unable to book the same segment twice.
    """
    claims = db.execute(
        "SELECT subject, start_at, end_at FROM work_claims WHERE handoff=? ORDER BY subject, start_at",
        (handoff,)).fetchall()
    for claim in claims:
        used, _released = rb_policy.split_claim(claim["start_at"], claim["end_at"], cancel_at)
        if used is None:
            continue
        db.execute("""
            INSERT OR IGNORE INTO work_cancel_readback
                (handoff, subject, claim_start_at, claim_end_at, start_at, end_at,
                 cancel_sequence, cancel_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
        """, (handoff, claim["subject"], claim["start_at"], claim["end_at"],
              used[0], used[1], cancel_sequence, cancel_at))


def detail(db, data):
    feeds.fields(data, ("handoff",))
    identity = feeds.token(data["handoff"], "handoff")
    current = get(db, identity)
    history = db.execute("SELECT sequence, action, actor, at, note, to_state FROM work_transitions WHERE handoff=? ORDER BY sequence",
                         (identity,))
    return present(db, current) | {"history": [dict(row) for row in history]}


def inbox(db, data):
    feeds.fields(data, (), ("state", "limit"))
    state = data.get("state", "review")
    if not isinstance(state, str) or state not in STATES:
        raise ValueError("Unknown handoff state")
    limit = feeds.number(data.get("limit", 20), "limit", 1, 100)
    items = db.execute("""
        SELECT h.id, h.plan_id, h.option_id, h.opened_by, h.sequence, p.start_at, p.end_at, p.version
        FROM work_handoffs h JOIN business_plans p USING(plan_id) WHERE h.state=?
        ORDER BY p.start_at, h.touched_at, h.id LIMIT ?
    """, (state, limit))
    return {"state": state, "handoffs": [dict(item) for item in items]}


def conflicts(db, data):
    feeds.fields(data, ("start_at", "end_at"), ("subject",))
    start, end = feeds.interval(data)
    claimed = occupied(db, start, end)
    if "subject" in data:
        target = feeds.token(data["subject"], "subject")
        claimed = [item for item in claimed if item["subject"] == target]
    return {"start_at": start, "end_at": end, "claims": claimed}


def cancel_event(db, handoff):
    row = db.execute("""
        SELECT sequence, action, actor, at, note, to_state FROM work_transitions
        WHERE handoff=? AND action='cancel' ORDER BY sequence DESC LIMIT 1
    """, (handoff,)).fetchone()
    return dict(row) if row is not None else None


def _claim_partition(db, row):
    """Partition every original claim of one order into used/released views.

    The original ``work_claims`` rows are the audit record and are never
    modified; the partition is derived from them plus the append-only
    ``work_cancel_readback`` retention rows.
    """
    identity = row["id"]
    state = row["state"]
    claims = db.execute(
        "SELECT subject, start_at, end_at FROM work_claims WHERE handoff=? ORDER BY subject, start_at",
        (identity,)).fetchall()
    retained = db.execute("""
        SELECT subject, claim_start_at, claim_end_at, start_at, end_at
        FROM work_cancel_readback WHERE handoff=? ORDER BY subject, start_at
    """, (identity,)).fetchall()
    retained_by_claim = {(item["subject"], item["claim_start_at"]): item for item in retained}
    claim_views, segments = [], []
    for claim in claims:
        original = {"subject": claim["subject"], "start_at": claim["start_at"], "end_at": claim["end_at"]}
        if state == "cancelled":
            record = retained_by_claim.get((claim["subject"], claim["start_at"]))
            if record is not None:
                used = {"subject": claim["subject"], "start_at": record["start_at"],
                        "end_at": record["end_at"], "kind": rb_policy.USED, "handoff": identity}
                released = []
                if record["end_at"] < claim["end_at"]:
                    released.append({"subject": claim["subject"], "start_at": record["end_at"],
                                     "end_at": claim["end_at"], "kind": rb_policy.RELEASED, "handoff": identity})
                claim_views.append({**original, "used": [used], "released": released})
                segments.append(used)
            else:
                # Cancelled at or before the window start: no elapsed part, the
                # whole original claim is released and no segment stays busy.
                released = {**original, "kind": rb_policy.RELEASED, "handoff": identity}
                claim_views.append({**original, "used": [], "released": [released]})
        else:
            kind = "completed" if state == "completed" else rb_policy.BOOKED
            live = {**original, "kind": kind, "handoff": identity}
            claim_views.append({**original, "used": [], "released": []})
            segments.append(live)
    return claim_views, segments


def readback_handoff(db, row):
    """Full cancellation-readback view for one original order identifier."""
    claim_views, segments = _claim_partition(db, row)
    return {"mode": "handoff", "handoff": row["id"], "state": row["state"],
            "plan_id": row["plan_id"], "option_id": row["option_id"],
            "sequence": row["sequence"], "touched_at": row["touched_at"],
            "cancel": cancel_event(db, row["id"]),
            "claims": claim_views, "segments": segments}


def readback_window(db, start=None, end=None, subject=None):
    """Window/segment readback with disjoint, reconciled occupancy and gaps."""
    segments = effective_segments(db, start, end, subject)
    low = start if start is not None else 0
    high = end if end is not None else feeds.MAX_AT
    accounting = rb_policy.account(segments, low, high)
    handoff_ids = sorted({segment["handoff"] for segment in segments
                          if segment["kind"] == rb_policy.USED})
    orders = []
    if handoff_ids:
        placeholders = ",".join("?" for _ in handoff_ids)
        event_rows = db.execute(f"""
            SELECT h.id AS handoff, h.state AS state,
                   t.sequence AS cancel_sequence, t.at AS cancel_at, t.actor AS cancel_actor
            FROM work_handoffs h
            LEFT JOIN work_transitions t ON t.handoff = h.id AND t.action = 'cancel'
            WHERE h.id IN ({placeholders})
            ORDER BY t.sequence DESC
        """, handoff_ids).fetchall()
        latest = {}
        for event in event_rows:
            latest.setdefault(event["handoff"], dict(event))
        orders = [latest[handoff_id] for handoff_id in handoff_ids if handoff_id in latest]
    return {"mode": "window", "start_at": start, "end_at": end, "subject": subject,
            "window_seconds": accounting["window_seconds"],
            "segments": segments, "accounting": accounting["by_subject"], "orders": orders}


def readback(db, data):
    """Cancel readback query: one order by id, or a whole/segment window.

    This is the primary ``readback`` / ``inspect-cancel-readback`` handler.

    Input forms:

    * ``{"handoff": "<original order id>"}`` — the original approval, its
      retained used prefix and its released gaps, all traceable to the order;
    * ``{"start_at": s, "end_at": e[, "subject": x]}`` — effective occupancy
      plus merged disjoint busy spans and free gaps for the queried window;
    * ``{}`` — the complete current readback partition.
    """
    if not isinstance(data, dict):
        raise ValueError("Expected a JSON object")
    extra = sorted(set(data) - {"handoff", "start_at", "end_at", "subject"})
    if extra:
        raise ValueError(f"Unsupported fields {extra}")
    if "handoff" in data:
        identity = feeds.token(data["handoff"], "handoff")
        return readback_handoff(db, get(db, identity))
    if "start_at" in data or "end_at" in data:
        start, end, subject = rb_policy.validate_window(data)
        return readback_window(db, start, end, subject)
    return readback_window(db, None, None, None)


# Descriptive alias used by kebab-case action registrations and importers.
cancel_readback = readback
