"""Cancel readback: used prefixes survive cancellation, gaps stay schedulable.

Covers the business consequences of cancelling an approved order around the
service window, the disjoint whole-window/segment accounting, retry and
concurrency invariants, persistence across restarts, and the 200-issue P95
readback budget.
"""
from concurrent.futures import ThreadPoolExecutor
import json
import math
import time
from http.client import HTTPConnection
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Thread
import unittest

from service.application import Application
from service.domain import handoffs, readback as readback_policy, workflow
from service.errors import ServiceError
from service.http_api import ApiServer
from service.scenario import load_steps, play
from tests import FIXTURE_DIRECTORY
from tests.test_domain_workflow import Workbench


S = 1796680600          # demo window start
E = 1796682400          # demo window end (1800 s)
OPEN_AT = 1796680008
APPROVE_AT = 1796680025


class SplitPolicyTests(unittest.TestCase):
    def test_cancel_before_start_releases_everything(self):
        used, released = readback_policy.split_claim(S, E, S - 1)
        self.assertIsNone(used)
        self.assertEqual(released, (S, E))
        used, released = readback_policy.split_claim(S, E, S)
        self.assertIsNone(used)
        self.assertEqual(released, (S, E))

    def test_cancel_inside_window_retains_elapsed_prefix(self):
        used, released = readback_policy.split_claim(S, E, S + 600)
        self.assertEqual(used, (S, S + 600))
        self.assertEqual(released, (S + 600, E))

    def test_cancel_at_or_after_end_retains_full_window(self):
        used, released = readback_policy.split_claim(S, E, E)
        self.assertEqual(used, (S, E))
        self.assertIsNone(released)
        used, released = readback_policy.split_claim(S, E, E + 9999)
        self.assertEqual(used, (S, E))
        self.assertIsNone(released)

    def test_half_open_boundaries_do_not_overlap(self):
        used, released = readback_policy.split_claim(0, 10, 4)
        self.assertEqual(used, (0, 4))
        self.assertEqual(released, (4, 10))
        self.assertEqual(readback_policy.union_intervals([(0, 4), (4, 10)]), [(0, 10)])

    def test_account_reconciles_whole_and_segmented_windows(self):
        segments = [
            {"subject": "issue-a", "start_at": 0, "end_at": 4},
            {"subject": "issue-a", "start_at": 4, "end_at": 10},
            {"subject": "issue-b", "start_at": 2, "end_at": 8},
        ]
        whole = readback_policy.account(segments, 0, 10)["by_subject"]
        self.assertEqual(whole["issue-a"]["occupied"], [{"start_at": 0, "end_at": 10}])
        self.assertEqual((whole["issue-a"]["busy_seconds"], whole["issue-a"]["free_seconds"]), (10, 0))
        self.assertEqual(whole["issue-b"]["occupied"], [{"start_at": 2, "end_at": 8}])
        self.assertEqual((whole["issue-b"]["busy_seconds"], whole["issue-b"]["free_seconds"]), (6, 4))
        chunks = [readback_policy.account(segments, lo, hi)["by_subject"].get("issue-a", {})
                  for lo, hi in ((0, 3), (3, 6), (6, 10))]
        self.assertEqual(sum(chunk.get("busy_seconds", 0) for chunk in chunks), 10)


class CancelReadbackFlowTests(Workbench):
    def setUp(self):
        super().setUp()
        self.start()  # stage + publish + clearance facts
        self.issue = self.plan["issue"]

    # -- helpers -----------------------------------------------------------

    def make_plan(self, plan_id, start=S, end=E, issue=None, **changes):
        data = dict(self.plan)
        data.update({"plan_id": plan_id, "start_at": start, "end_at": end})
        if issue is not None:
            data["issue"] = issue
        data.update(changes)
        return self.app.dispatch("balance-newsletter-editions", data)[0]

    def first_option(self, plan_id):
        proposal = self.app.dispatch("inspect-proposal", {"plan_id": plan_id})[0]
        self.assertTrue(proposal["options"], f"plan {plan_id} has no options")
        return proposal["options"][0]["id"]

    def open_order(self, plan_id, handoff, at=OPEN_AT, option_id=None, actor="op-lin"):
        return self.app.dispatch("open-newsletter-layout", {
            "handoff": handoff, "plan_id": plan_id,
            "option_id": option_id or self.first_option(plan_id),
            "actor": actor, "at": at})[0]

    def approve_order(self, handoff, expected_sequence=1, at=APPROVE_AT, actor="op-mira"):
        return self.app.dispatch("review-newsletter-layout", {
            "handoff": handoff, "expected_sequence": expected_sequence,
            "action": "approve", "actor": actor, "at": at,
            "note": "复核本地状态和候选承诺"})[0]

    def cancel_order(self, handoff, at, expected_sequence=2, actor="op-mira",
                     note="窗口已开始，取消并回读已用时段"):
        return self.app.dispatch("review-newsletter-layout", {
            "handoff": handoff, "expected_sequence": expected_sequence,
            "action": "cancel", "actor": actor, "at": at, "note": note})[0]

    def readback_action(self, payload, action="inspect-cancel-readback"):
        return self.app.dispatch(action, payload)[0]

    def occupied(self, start=S, end=E):
        with self.app.storage.connection() as db:
            return handoffs.occupied(db, start, end)

    # -- core requirement --------------------------------------------------

    def test_canonical_workbench_cancel_after_start_pattern(self):
        # Mirrors tests/test_handoffs.py setup: demo steps 0-4, then the
        # step-7 approval payload is reused for a post-start cancel.
        self.run_step(3)  # first-match plan (issue december-round, [S, E))
        self.run_step(4)  # open first-review
        self.assertEqual(self.approval()["state"], "approved")
        cut = self.plan["start_at"] + 900
        cancelled = self.approval(action="cancel", expected_sequence=2, at=cut)
        self.assertEqual(cancelled["state"], "cancelled")
        with self.app.storage.connection() as db:
            shown = handoffs.occupied(db, self.plan["start_at"], self.plan["end_at"])
        self.assertEqual(shown, [{"subject": self.plan["issue"],
                                  "start_at": self.plan["start_at"], "end_at": cut}])
        # A later plan reusing the same issue window that bites the used prefix
        # is saved as no_match instead of silently double-booking.
        later = self.run_step(3, plan_id="after-cancel-match",
                              start_at=cut - 100, end_at=cut + 100)
        self.assertEqual(later["status"], "no_match")

    def test_cancel_after_start_keeps_used_prefix_in_readback(self):
        self.make_plan("rb-main")
        self.open_order("rb-main", "rb-main-review")
        approved = self.approve_order("rb-main-review")
        self.assertEqual(approved["state"], "approved")

        cut = S + 600
        cancelled = self.cancel_order("rb-main-review", cut)
        self.assertEqual(cancelled["state"], "cancelled")
        self.assertEqual(cancelled["sequence"], 3)

        # The occupancy readback no longer loses the elapsed segment.
        self.assertEqual(self.occupied(),
                         [{"subject": self.issue, "start_at": S, "end_at": cut}])

        # The original claim row and approval transition remain by original id.
        with self.app.storage.connection() as db:
            original = db.execute(
                "SELECT subject, start_at, end_at FROM work_claims "
                "WHERE handoff='rb-main-review'").fetchall()
            self.assertEqual([tuple(row) for row in original], [(self.issue, S, E)])
            history = [row["action"] for row in db.execute(
                "SELECT action FROM work_transitions WHERE handoff='rb-main-review' ORDER BY sequence")]
            retained_count = db.execute(
                "SELECT count(*) FROM work_cancel_readback WHERE handoff='rb-main-review'").fetchone()[0]
        self.assertEqual(history, ["open", "approve", "cancel"])
        self.assertEqual(retained_count, 1)

        # Per-order readback partitions used prefix vs released tail.
        view = self.readback_action({"handoff": "rb-main-review"})
        self.assertEqual(view["mode"], "handoff")
        partition = view["claims"][0]
        self.assertEqual(partition["used"], [{
            "subject": self.issue, "start_at": S, "end_at": cut,
            "kind": "used", "handoff": "rb-main-review"}])
        self.assertEqual(partition["released"], [{
            "subject": self.issue, "start_at": cut, "end_at": E,
            "kind": "released", "handoff": "rb-main-review"}])

        # The handoff detail view carries the same readback and full history.
        detail = self.app.dispatch("inspect-handoff", {"handoff": "rb-main-review"})[0]
        self.assertEqual(detail["readback"]["segments"], view["segments"])
        self.assertEqual([event["action"] for event in detail["history"]],
                         ["open", "approve", "cancel"])

        # The legacy slot inspection now reports the retained segment too.
        slots = self.app.dispatch("inspect-claimed-slots",
                                  {"start_at": S, "end_at": E})[0]
        self.assertEqual(slots["claims"], self.occupied())

    def test_later_plan_overlapping_used_prefix_is_no_match(self):
        self.make_plan("rb-main")
        self.open_order("rb-main", "rb-main-review")
        self.approve_order("rb-main-review")
        cut = S + 600
        self.cancel_order("rb-main-review", cut)

        # A later plan whose window bites into the retained prefix cannot be
        # recommended for the same issue: the issue claim conflicts.
        overlap = self.make_plan("rb-overlap", start=cut - 300, end=cut + 300)
        self.assertEqual(overlap["status"], "no_match")
        self.assertEqual(overlap["omissions"][self.issue], "issue_already_assigned")

        # A later plan confined to the released tail is schedulable and can be
        # approved against the touching retained boundary.
        tail = self.make_plan("rb-tail", start=cut, end=E)
        self.assertEqual(tail["status"], "recommendations")
        self.open_order("rb-tail", "rb-tail-review", at=cut)
        approved_tail = self.approve_order("rb-tail-review", at=cut)
        self.assertEqual(approved_tail["state"], "approved")

        segments = self.occupied()
        self.assertEqual(segments, [
            {"subject": self.issue, "start_at": S, "end_at": cut},
            {"subject": self.issue, "start_at": cut, "end_at": E},
        ])
        # The tiled readback covers the whole window exactly once.
        window = self.readback_action({"start_at": S, "end_at": E})
        account = window["accounting"][self.issue]
        self.assertEqual(account["occupied"], [{"start_at": S, "end_at": E}])
        self.assertEqual((account["busy_seconds"], account["free_seconds"]), (E - S, 0))

    def test_waiting_tail_order_is_released_by_split_cancellation(self):
        cut = S + 600
        # Both plans are saved before any approval (no occupancy yet).
        self.make_plan("rb-main")
        self.make_plan("rb-tail", start=cut, end=E)
        self.open_order("rb-main", "rb-main-review")
        self.open_order("rb-tail", "rb-tail-review", at=OPEN_AT)
        self.approve_order("rb-main-review")

        # While the main order holds the full window, the tail approval clashes.
        with self.assertRaises(ServiceError) as failure:
            self.approve_order("rb-tail-review")
        self.assertEqual(failure.exception.code, "capacity_taken")

        # Cancelling the main order after start keeps only [S, cut); the tail
        # window [cut, E) touches the retained boundary and is now approvable.
        self.cancel_order("rb-main-review", cut)
        tail = self.approve_order("rb-tail-review")
        self.assertEqual(tail["state"], "approved")
        self.assertEqual(self.occupied(), [
            {"subject": self.issue, "start_at": S, "end_at": cut},
            {"subject": self.issue, "start_at": cut, "end_at": E},
        ])

    def test_cancel_before_start_releases_full_claim(self):
        self.make_plan("rb-early")
        self.open_order("rb-early", "rb-early-review")
        self.approve_order("rb-early-review")
        self.cancel_order("rb-early-review", APPROVE_AT)  # still before S
        self.assertEqual(self.occupied(), [])
        view = self.readback_action({"handoff": "rb-early-review"})
        self.assertEqual(view["claims"][0]["used"], [])
        self.assertEqual(view["claims"][0]["released"][0]["start_at"], S)
        self.assertEqual(view["claims"][0]["released"][0]["end_at"], E)

    def test_cancel_after_end_retains_full_claim_as_used(self):
        self.make_plan("rb-late")
        self.open_order("rb-late", "rb-late-review")
        self.approve_order("rb-late-review")
        self.cancel_order("rb-late-review", E + 120)
        self.assertEqual(self.occupied(), [{"subject": self.issue, "start_at": S, "end_at": E}])
        view = self.readback_action({"handoff": "rb-late-review"})
        self.assertEqual(view["claims"][0]["used"][0]["kind"], "used")
        self.assertEqual(view["claims"][0]["released"], [])

    # -- no duplication / omission across queries ---------------------------

    def test_whole_and_segmented_queries_reconcile_without_double_count(self):
        c1 = S + 600
        c2 = S + 1200
        self.make_plan("chain-1", start=S, end=E)
        self.make_plan("chain-2", start=c1, end=E)
        self.make_plan("chain-3", start=c2, end=E)
        self.open_order("chain-1", "chain-1-review")
        self.open_order("chain-2", "chain-2-review")
        self.open_order("chain-3", "chain-3-review")
        self.approve_order("chain-1-review")
        self.cancel_order("chain-1-review", c1)
        self.approve_order("chain-2-review", at=c1)
        self.cancel_order("chain-2-review", c2)
        self.approve_order("chain-3-review", at=c2)

        raw = self.occupied()
        self.assertEqual(raw, [
            {"subject": self.issue, "start_at": S, "end_at": c1},
            {"subject": self.issue, "start_at": c1, "end_at": c2},
            {"subject": self.issue, "start_at": c2, "end_at": E},
        ])

        whole = self.readback_action({"start_at": S, "end_at": E})
        merged = whole["accounting"][self.issue]
        self.assertEqual(merged["occupied"], [{"start_at": S, "end_at": E}])
        self.assertEqual(merged["busy_seconds"], E - S)

        chunks = [(S, c1), (c1, c2), (c2, E)]
        totals = []
        for lo, hi in chunks:
            part = self.readback_action({"start_at": lo, "end_at": hi, "subject": self.issue})
            totals.append(part["accounting"][self.issue]["busy_seconds"])
        self.assertEqual(totals, [c1 - S, c2 - c1, E - c2])
        self.assertEqual(sum(totals), E - S)

        # An arbitrary overlapping segment clips and reconciles exactly too.
        probe = self.readback_action({"start_at": S + 300, "end_at": c2 + 300})
        probe_account = probe["accounting"][self.issue]
        self.assertEqual(probe_account["busy_seconds"] + probe_account["free_seconds"],
                         c2 + 300 - (S + 300))

    def test_subject_filter_and_empty_window_are_supported(self):
        self.make_plan("rb-main")
        self.open_order("rb-main", "rb-main-review")
        self.approve_order("rb-main-review")
        self.cancel_order("rb-main-review", S + 600)
        only = self.readback_action({"start_at": S, "end_at": E, "subject": self.issue})
        self.assertEqual(only["subject"], self.issue)
        self.assertEqual(set(only["accounting"]), {self.issue})
        other = self.readback_action({"start_at": S, "end_at": E, "subject": "nobody"})
        self.assertEqual(other["segments"], [])
        self.assertEqual(other["accounting"], {})
        everything = self.readback_action({})
        self.assertEqual(everything["mode"], "window")
        self.assertTrue(any(segment["handoff"] == "rb-main-review"
                            for segment in everything["segments"]))

    def test_action_aliases_all_serve_the_readback(self):
        self.make_plan("rb-main")
        self.open_order("rb-main", "rb-main-review")
        self.approve_order("rb-main-review")
        self.cancel_order("rb-main-review", S + 600)
        for action in ("readback", "inspect-cancel-readback", "cancel-readback",
                       "inspect-cancelled-slots", "readback-cancelled-slots"):
            view = self.readback_action({"handoff": "rb-main-review"}, action=action)
            self.assertEqual(view["handoff"], "rb-main-review", action)
        # The domain handler is also directly callable under its module name.
        with self.app.storage.connection() as db:
            direct = handoffs.readback(db, {"handoff": "rb-main-review"})
            self.assertEqual(direct["mode"], "handoff")
            from service.domain import cancel_readback as cr_module
            self.assertIs(cr_module.cancel_readback, handoffs.readback)
            policy_direct = cr_module.split_claim(S, E, S + 600)
            self.assertEqual(policy_direct[0], (S, S + 600))

    def test_invalid_readback_inputs_are_structured(self):
        with self.assertRaises(ServiceError) as failure:
            self.readback_action({"handoff": "missing-order"})
        self.assertEqual(failure.exception.code, "handoff_unknown")
        with self.assertRaises(ServiceError) as failure:
            self.readback_action({"start_at": S})
        self.assertEqual(failure.exception.status, 422)
        with self.assertRaises(ServiceError) as failure:
            self.readback_action({"handoff": "rb-main", "bogus": 1})
        self.assertEqual(failure.exception.status, 422)

    # -- retry / concurrency / persistence ---------------------------------

    def test_identical_cancel_retry_creates_one_readback(self):
        self.make_plan("rb-main")
        self.open_order("rb-main", "rb-main-review")
        self.approve_order("rb-main-review")
        note = "取消并回读已用时段"
        first = self.cancel_order("rb-main-review", S + 600, note=note)
        retry = self.cancel_order("rb-main-review", S + 600, note=note)
        self.assertEqual(first["state"], retry["state"], "cancelled")
        self.assertEqual(retry["sequence"], 3)
        with self.app.storage.connection() as db:
            history = [row["action"] for row in db.execute(
                "SELECT action FROM work_transitions WHERE handoff='rb-main-review' ORDER BY sequence")]
            readback_rows = db.execute(
                "SELECT count(*) FROM work_cancel_readback WHERE handoff='rb-main-review'").fetchone()[0]
            claims = db.execute(
                "SELECT count(*) FROM work_claims WHERE handoff='rb-main-review'").fetchone()[0]
        self.assertEqual(history, ["open", "approve", "cancel"])
        self.assertEqual(readback_rows, 1)
        self.assertEqual(claims, 1)

    def test_concurrent_identical_cancels_book_segment_once(self):
        self.make_plan("rb-main")
        self.open_order("rb-main", "rb-main-review")
        self.approve_order("rb-main-review")
        body = {
            "handoff": "rb-main-review", "expected_sequence": 2, "action": "cancel",
            "actor": "op-mira", "at": S + 600, "note": "并发取消同一单"}
        with ThreadPoolExecutor(max_workers=8) as pool:
            results = list(pool.map(lambda _: self.app.dispatch(
                "review-newsletter-layout", dict(body)), range(8)))
        self.assertTrue(all(result[0]["state"] == "cancelled" for result in results))
        with self.app.storage.connection() as db:
            cancel_events = db.execute(
                "SELECT count(*) FROM work_transitions WHERE handoff='rb-main-review' AND action='cancel'").fetchone()[0]
            readback_rows = db.execute(
                "SELECT count(*) FROM work_cancel_readback WHERE handoff='rb-main-review'").fetchone()[0]
        self.assertEqual(cancel_events, 1)
        self.assertEqual(readback_rows, 1)
        self.assertEqual(self.occupied(), [{"subject": self.issue, "start_at": S, "end_at": S + 600}])

    def test_concurrent_approvals_do_not_double_book(self):
        self.make_plan("rb-a")
        self.make_plan("rb-b")
        self.open_order("rb-a", "rb-a-review", actor="op-lin-a")
        self.open_order("rb-b", "rb-b-review", actor="op-lin-b")

        def approve(handoff, actor):
            try:
                result = self.app.dispatch("review-newsletter-layout", {
                    "handoff": handoff, "expected_sequence": 1, "action": "approve",
                    "actor": actor, "at": APPROVE_AT, "note": "并发审批"})[0]
                return ("ok", result["state"])
            except ServiceError as exc:
                return ("error", exc.code)

        with ThreadPoolExecutor(max_workers=2) as pool:
            outcomes = list(pool.map(lambda args: approve(*args),
                                    [("rb-a-review", "op-mira-a"), ("rb-b-review", "op-mira-b")]))
        self.assertEqual(sorted(outcomes), [("error", "capacity_taken"), ("ok", "approved")])
        with self.app.storage.connection() as db:
            booked = db.execute(
                "SELECT count(*) FROM work_claims WHERE subject=? AND start_at=? AND end_at=?",
                (self.issue, S, E)).fetchone()[0]
            approved = db.execute(
                "SELECT count(*) FROM work_handoffs WHERE state='approved'").fetchone()[0]
        self.assertEqual(booked, 1)
        self.assertEqual(approved, 1)

    def test_readback_survives_process_restart_and_backfills_legacy_cancel(self):
        self.make_plan("rb-main")
        self.open_order("rb-main", "rb-main-review")
        self.approve_order("rb-main-review")
        self.cancel_order("rb-main-review", S + 600)

        restarted = Application(self.path, workflow.configure, workflow.ACTIONS, workflow.REPLAY_ACTIONS)
        view = restarted.dispatch("inspect-cancel-readback",
                                 {"handoff": "rb-main-review"})[0]
        self.assertEqual(view["claims"][0]["used"][0]["end_at"], S + 600)
        with restarted.storage.connection() as db:
            self.assertEqual(handoffs.occupied(db, S, E),
                             [{"subject": self.issue, "start_at": S, "end_at": S + 600}])

        # Simulate a database that cancelled before the readback table existed
        # and let configure's idempotent backfill reconstruct the prefix.
        with self.app.storage.connection() as db:
            with self.app.storage.transaction(db):
                db.execute("DELETE FROM work_cancel_readback")
                workflow.configure(db)
                rows = db.execute(
                    "SELECT start_at, end_at FROM work_cancel_readback "
                    "WHERE handoff='rb-main-review'").fetchall()
        self.assertEqual([tuple(row) for row in rows], [(S, S + 600)])

    # -- HTTP transport -----------------------------------------------------

    def test_http_serves_readback_action_and_discovers_aliases(self):
        self.make_plan("rb-main")
        self.open_order("rb-main", "rb-main-review")
        self.approve_order("rb-main-review")
        self.cancel_order("rb-main-review", S + 600)

        server = ApiServer(("127.0.0.1", 0), self.app)
        worker = Thread(target=server.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True)
        worker.start()
        self.addCleanup(server.shutdown)
        self.addCleanup(server.server_close)
        self.addCleanup(worker.join, 2)

        conn = HTTPConnection(*server.server_address, timeout=5)
        self.addCleanup(conn.close)
        conn.request("GET", "/v1/actions")
        response = conn.getresponse()
        actions = json.loads(response.read())["actions"]
        for name in ("inspect-cancel-readback", "cancel-readback", "inspect-cancelled-slots"):
            self.assertIn(name, actions)

        body = json.dumps({"handoff": "rb-main-review"})
        conn.request("POST", "/v1/actions/inspect-cancel-readback", body,
                     {"Content-Type": "application/json", "Content-Length": str(len(body))})
        response = conn.getresponse()
        self.assertEqual(response.status, 200)
        payload = json.loads(response.read())
        self.assertFalse(payload["replayed"])
        self.assertEqual(payload["result"]["mode"], "handoff")
        self.assertEqual(payload["result"]["claims"][0]["used"][0]["end_at"], S + 600)

    # -- documented scenario ------------------------------------------------

    # The fixture scenario is played against a fresh database in
    # CancelReadbackScenarioTests below.

    # -- performance: 200 issues, P95 readback under 2 seconds -------------

    def test_200_issue_readback_p95_is_under_two_seconds(self):
        base = 1_796_000_000
        span = 1000
        query_end = base + 200 * span + 10_000
        with self.app.storage.connection() as db:
            db.execute(
                "INSERT INTO business_plans(plan_id, version, digest, request, options, omissions, "
                "known_at, start_at, end_at) VALUES ('perf-plan', 1, 'perf-digest', '{}', '[]', '{}', "
                "?, ?, ?)", (base - 10_000, base, query_end))
            for i in range(200):
                subject = f"perf-issue-{i:03d}"
                start = base + i * span
                end = start + 1800
                cut = start + 600
                hid = f"perf-handoff-{i:03d}"
                db.execute(
                    "INSERT INTO work_handoffs(id, plan_id, option_id, opened_by, touched_at, "
                    "state, sequence) VALUES (?, 'perf-plan', ?, 'op-perf', ?, 'cancelled', 3)",
                    (hid, f"perf-option-{i:03d}", cut))
                db.executemany("INSERT INTO work_transitions(handoff, sequence, action, actor, at, note, to_state) "
                               "VALUES (?, ?, ?, ?, ?, '', ?)", [
                                   (hid, 1, "open", "op-perf", start - 10, "review"),
                                   (hid, 2, "approve", "op-review", start - 5, "approved"),
                                   (hid, 3, "cancel", "op-review", cut, "cancelled")])
                db.execute("INSERT INTO work_claims(handoff, subject, start_at, end_at) VALUES (?, ?, ?, ?)",
                           (hid, subject, start, end))
                db.execute("""
                    INSERT INTO work_cancel_readback(handoff, subject, claim_start_at, claim_end_at,
                                                     start_at, end_at, cancel_sequence, cancel_at)
                    VALUES (?, ?, ?, ?, ?, ?, 3, ?)
                """, (hid, subject, start, end, start, cut, cut))

        # Direct readback calls over the 200-issue dataset.
        with self.app.storage.connection() as db:
            first = handoffs.readback_window(db, base, query_end)
            self.assertEqual(len(first["segments"]), 200)
            self.assertEqual(len(first["accounting"]), 200)
            latencies = []
            for _ in range(200):
                begun = time.perf_counter()
                handoffs.readback_window(db, base, query_end)
                latencies.append(time.perf_counter() - begun)
        p95 = sorted(latencies)[math.ceil(0.95 * len(latencies)) - 1]
        self.assertLess(p95, 2.0, f"readback P95 was {p95:.3f}s")

        # The served action path (dispatch + audit transaction) meets the budget too.
        action_latencies = []
        payload = {"start_at": base, "end_at": query_end}
        for _ in range(100):
            begun = time.perf_counter()
            self.app.dispatch("inspect-cancel-readback", payload)
            action_latencies.append(time.perf_counter() - begun)
        action_p95 = sorted(action_latencies)[math.ceil(0.95 * len(action_latencies)) - 1]
        self.assertLess(action_p95, 2.0, f"action readback P95 was {action_p95:.3f}s")


class CancelReadbackScenarioTests(unittest.TestCase):
    def test_cancel_readback_fixture_scenario_plays_on_fresh_database(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        app = Application(Path(directory.name) / "readback-scenario.sqlite3",
                         workflow.configure, workflow.ACTIONS, workflow.REPLAY_ACTIONS)
        steps = load_steps(FIXTURE_DIRECTORY / "cancel-readback.json")
        result = play(app, steps)
        self.assertEqual(result["passed"], len(steps))

        window = app.dispatch("inspect-cancel-readback",
                              {"start_at": S, "end_at": E, "subject": "rb-round"})[0]
        account = window["accounting"]["rb-round"]
        self.assertEqual(account["occupied"], [{"start_at": S, "end_at": E}])
        self.assertEqual(account["busy_seconds"], E - S)
