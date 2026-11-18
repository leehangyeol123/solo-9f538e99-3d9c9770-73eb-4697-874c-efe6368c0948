"""Deterministic outbox-scheduler tests (no network, no third-party deps).

Covers the interleavings from the incident:
  * recovery of A waiting behind an unacknowledged firing of A
  * a due firing of B must still go out while A is blocked (no global stall)
  * two workers must never both lease the same notification
  * timeout/worker-stop/process-crash leave the same notification_no retryable
  * a late result from an expired lease must not overwrite a newer outcome

Run:  python3 -I tests/test_outbox.py
"""
from __future__ import annotations

import os
import shutil
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from common import service  # noqa: E402
from common.db import init_db, connect, close  # noqa: E402


class OutboxTestCase(unittest.TestCase):
    def setUp(self) -> None:
        self.tmpdir = tempfile.mkdtemp(prefix="outbox-")
        self.db_path = os.path.join(self.tmpdir, "alerts.db")
        init_db(self.db_path)
        self.conn = connect(self.db_path)
        self.calls: list[dict] = []
        self.received: list[str] = []
        self._no = 0

    def tearDown(self) -> None:
        close(self.conn)
        shutil.rmtree(self.tmpdir, ignore_errors=True)

    # -- helpers ----------------------------------------------------------- #
    def event(self, fp: str, seq: int, kind: str, summary: str = "s") -> None:
        service.ingest_event(
            self.conn,
            {"fingerprint": fp, "seq": seq, "kind": kind, "summary": summary},
        )

    def rows(self) -> dict[str, dict]:
        return {r["notification_no"]: r for r in service.list_notifications(self.conn)}

    def ok_send(self, payload: dict):
        self.calls.append(payload)
        self.received.append(payload["notification_no"])
        return True, None

    def fail_send(self, payload: dict):
        self.calls.append(payload)
        return False, "simulated timeout"

    # -- ordering ---------------------------------------------------------- #
    def test_01_recovery_never_overtakes_unacked_firing_same_fingerprint(self):
        self.event("A", 1, "firing")
        self.event("A", 2, "recovery")
        results = service.dispatch_pending(self.conn, self.fail_send, worker_id="w1")
        # only the firing may be attempted; the recovery must stay blocked
        self.assertEqual([c["kind"] for c in self.calls], ["firing"])
        self.assertTrue(results and results[0]["delivered"] is False)
        rows = self.rows()
        self.assertEqual(rows["A#r1:firing"]["status"], "pending")
        self.assertEqual(rows["A#r1:recovery"]["status"], "pending")
        self.assertGreater(rows["A#r1:recovery"]["next_retry_at"], 0)
        # once the firing is acknowledged the recovery follows on the next tick
        self.calls.clear()
        fired_again = service.dispatch_pending(
            self.conn, self.ok_send, now=time.time() + 60, worker_id="w1"
        )
        self.assertEqual([c["kind"] for c in self.calls], ["firing", "recovery"])
        self.assertEqual([r["notification_no"] for r in fired_again],
                         ["A#r1:firing", "A#r1:recovery"])

    def test_02_blocked_fingerprint_does_not_stall_due_fingerprint(self):
        # A: firing unacked, recovery enqueued => A's head is blocked
        self.event("A", 1, "firing")
        self.event("A", 2, "recovery")
        # B: a due firing
        self.event("B", 1, "firing")

        seen: list[str] = []

        def send(payload):
            seen.append(payload["notification_no"])
            if payload["fingerprint"] == "A":
                return False, "A endpoint times out"
            return True, None

        service.dispatch_pending(self.conn, send, worker_id="w1")
        # B must be delivered in the same tick even though A's head keeps failing
        self.assertIn("B#r1:firing", seen)
        self.assertEqual(self.rows()["B#r1:firing"]["status"], "delivered")
        # A's recovery was never attempted
        self.assertNotIn("A#r1:recovery", seen)

    def test_03_order_is_by_enqueue_not_by_retry_deadline(self):
        # A firing is due now; A recovery is enqueued later with next_retry_at
        # set in the past (simulating reclaimed/leaked state). It must still
        # not overtake the firing.
        self.event("A", 1, "firing")
        self.event("A", 2, "recovery")
        self.conn.execute(
            "UPDATE notifications SET next_retry_at=0 WHERE notification_no='A#r1:recovery'"
        )
        self.conn.commit()
        service.dispatch_pending(self.conn, self.fail_send, worker_id="w1")
        self.assertEqual([c["kind"] for c in self.calls], ["firing"])

    # -- lease / fencing --------------------------------------------------- #
    def test_04_concurrent_workers_never_double_send(self):
        for i in range(12):
            self.event(f"fp{i}", 1, "firing")

        # A barrier makes both workers wake up together and contend.
        barrier = threading.Barrier(2)
        in_flight = threading.Lock()
        active: set[str] = set()
        overlaps: list[str] = []
        calls: list[str] = []
        calls_lock = threading.Lock()

        def send(payload):
            no = payload["notification_no"]
            with calls_lock:
                calls.append(no)
            with in_flight:
                if no in active:
                    overlaps.append(no)
                active.add(no)
            time.sleep(0.02)
            with in_flight:
                active.discard(no)
            return True, None

        def worker(name: str):
            barrier.wait()
            service.dispatch_pending(self.conn, send, worker_id=name, max_batch=50)

        threads = [threading.Thread(target=worker, args=(f"w{i}",)) for i in range(2)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=10)

        self.assertEqual(overlaps, [], "two workers sent the same notification")
        self.assertEqual(len(calls), len(set(calls)), "notification sent more than once")
        self.assertEqual(len(calls), 12)
        for row in self.rows().values():
            self.assertEqual(row["status"], "delivered")

    def test_05_lease_timeout_is_retried_with_same_number(self):
        self.event("A", 1, "firing")
        t0 = time.time()
        from common.db import transaction

        # w1 claims the row and its HTTP call hangs; the lease is 5s.
        with transaction(self.conn):
            claimed = service._claim_next(self.conn, "w1", t0, lease_seconds=5.0)
        self.assertEqual(claimed["notification_no"], "A#r1:firing")
        self.assertEqual(self.rows()["A#r1:firing"]["status"], "in_transit")

        calls2: list[dict] = []

        def send2(payload):
            calls2.append(payload)
            return True, None

        # Before expiry: another worker must not touch the in-flight row.
        service.dispatch_pending(
            self.conn, send2, now=t0 + 1.0, worker_id="w2", lease_seconds=5.0
        )
        self.assertEqual(calls2, [])
        self.assertEqual(self.rows()["A#r1:firing"]["status"], "in_transit")

        # After expiry: w2 retries the *same* notification number, successful.
        service.dispatch_pending(
            self.conn, send2, now=t0 + 6.0, worker_id="w2", lease_seconds=5.0
        )
        self.assertEqual([p["notification_no"] for p in calls2], ["A#r1:firing"])
        row = self.rows()["A#r1:firing"]
        self.assertEqual(row["status"], "delivered")
        self.assertEqual(row["attempts"], 2)
        self.assertEqual(row["lease_owner"], None)

        # w1's late hang-failure is fenced: it cannot reopen the delivered row.
        with transaction(self.conn):
            late = service._finish(
                self.conn, claimed, "w1", False, "timeout", now=t0 + 7.0
            )
        self.assertTrue(late and late.get("stale_result"))
        self.assertEqual(self.rows()["A#r1:firing"]["status"], "delivered")

    def test_06_worker_stop_releases_lease_for_immediate_retry(self):
        self.event("A", 1, "firing")
        t0 = time.time()
        # simulate a worker that claimed the row and then died mid-send:
        # claim directly, bypassing _finish.
        from common.db import transaction
        with transaction(self.conn):
            service._reclaim_expired_leases(self.conn, t0)
            claimed = service._claim_next(self.conn, "w1", t0, 30.0)
        self.assertIsNotNone(claimed)
        self.assertEqual(self.rows()["A#r1:firing"]["status"], "in_transit")

        service.release_leases(self.conn, "w1", now=t0 + 1)
        self.assertEqual(self.rows()["A#r1:firing"]["status"], "pending")

        calls: list[dict] = []
        service.dispatch_pending(
            self.conn,
            lambda p: (calls.append(p), (True, None))[1],
            now=t0 + 1.5, worker_id="w2",
        )
        self.assertEqual([p["notification_no"] for p in calls], ["A#r1:firing"])

    def test_07_process_crash_rows_become_claimable_on_restart(self):
        self.event("A", 1, "firing")
        # mimic a hard kill while in_transit, then a fresh process opening the DB
        self.conn.execute(
            "UPDATE notifications SET status='in_transit', attempts=1, "
            "lease_owner='dead-worker', lease_expires_at=NULL WHERE id=1"
        )
        self.conn.commit()
        close(self.conn)

        init_db(self.db_path)  # startup migration path
        self.conn = connect(self.db_path)
        row = self.rows()["A#r1:firing"]
        self.assertEqual(row["status"], "pending")

        calls: list[dict] = []
        service.dispatch_pending(
            self.conn,
            lambda p: (calls.append(p), (True, None))[1],
            worker_id="fresh",
        )
        self.assertEqual([p["notification_no"] for p in calls], ["A#r1:firing"])
        self.assertEqual(self.rows()["A#r1:firing"]["status"], "delivered")

    def test_08_late_result_from_expired_lease_cannot_overwrite_new_result(self):
        self.event("A", 1, "firing")
        t0 = time.time()
        from common.db import transaction

        # w1 claims the row with a short lease, then stalls
        with transaction(self.conn):
            claimed1 = service._claim_next(self.conn, "w1", t0, lease_seconds=1.0)
        self.assertIsNotNone(claimed1)

        # lease expires; w2 reclaims and successfully delivers
        calls: list[dict] = []
        service.dispatch_pending(
            self.conn,
            lambda p: (calls.append(p), (True, None))[1],
            now=t0 + 2.0, worker_id="w2", lease_seconds=5.0,
        )
        self.assertEqual([p["notification_no"] for p in calls], ["A#r1:firing"])
        row = self.rows()["A#r1:firing"]
        self.assertEqual(row["status"], "delivered")
        delivered_at = row["delivered_at"]

        # w1 finally reports success (late). It must be discarded, and in
        # particular must not overwrite the newer outcome or re-open the row.
        with transaction(self.conn):
            late = service._finish(
                self.conn, claimed1, "w1", True, None, now=t0 + 3.0
            )
        self.assertTrue(late and late.get("stale_result"))
        row = self.rows()["A#r1:firing"]
        self.assertEqual(row["status"], "delivered")
        self.assertEqual(row["delivered_at"], delivered_at)

    def test_09_late_failure_from_expired_lease_cannot_reopen_delivered_row(self):
        self.event("A", 1, "firing")
        t0 = time.time()
        from common.db import transaction

        with transaction(self.conn):
            claimed1 = service._claim_next(self.conn, "w1", t0, lease_seconds=1.0)
        service.dispatch_pending(
            self.conn,
            lambda p: (True, None),
            now=t0 + 2.0, worker_id="w2", lease_seconds=5.0,
        )
        self.assertEqual(self.rows()["A#r1:firing"]["status"], "delivered")

        # A late *failure* report is equally stale: it must not flip the row
        # back to pending and cause a duplicate delivery.
        with transaction(self.conn):
            late = service._finish(
                self.conn, claimed1, "w1", False, "late timeout", now=t0 + 3.0
            )
        self.assertTrue(late and late.get("stale_result"))
        self.assertEqual(self.rows()["A#r1:firing"]["status"], "delivered")

    def test_10_two_connections_compete_for_the_same_row(self):
        # Mirrors two processes: separate SQLite connections on the same file.
        other = connect(self.db_path)
        try:
            self.event("A", 1, "firing")
            t0 = time.time()
            from common.db import transaction

            with transaction(self.conn):
                a = service._claim_next(self.conn, "proc1", t0, 5.0)
            with transaction(other):
                b = service._claim_next(other, "proc2", t0, 5.0)
            self.assertIsNotNone(a)
            self.assertIsNone(b, "second process must not lease an in-transit row")
        finally:
            close(other)

    def test_11_multi_round_order_across_workers(self):
        for seq, kind in [(1, "firing"), (2, "recovery"), (3, "firing"), (4, "recovery")]:
            self.event("A", seq, kind)
        other = connect(self.db_path)
        try:
            # alternate workers so every round is delivered by a different one
            for i in range(4):
                conn = self.conn if i % 2 == 0 else other
                worker = f"w{i}"
                service.dispatch_pending(
                    conn,
                    lambda p: (self.received.append(p["notification_no"]), (True, None))[1],
                    worker_id=worker,
                )
        finally:
            close(other)
        self.assertEqual(self.received,
                         ["A#r1:firing", "A#r1:recovery",
                          "A#r2:firing", "A#r2:recovery"])

    def test_12_concurrent_workers_preserve_per_fingerprint_order(self):
        # Several fingerprints, each with firing+recovery, delivered by two
        # concurrent workers racing on the same outbox.
        fps = [f"F{i}" for i in range(5)]
        for fp in fps:
            self.event(fp, 1, "firing")
            self.event(fp, 2, "recovery")

        sent: list[dict] = []
        lock = threading.Lock()
        barrier = threading.Barrier(2)

        def send(payload):
            with lock:
                sent.append(dict(payload))
            time.sleep(0.005)
            return True, None

        def worker(name):
            barrier.wait()
            service.dispatch_pending(self.conn, send, worker_id=name, max_batch=100)

        threads = [threading.Thread(target=worker, args=(f"w{i}",)) for i in range(2)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=10)

        for fp in fps:
            kinds = [p["kind"] for p in sent if p["fingerprint"] == fp]
            self.assertEqual(kinds, ["firing", "recovery"], fp)
        nos = [p["notification_no"] for p in sent]
        self.assertEqual(len(nos), len(set(nos)))
        self.assertEqual(len(nos), 10)
        for row in self.rows().values():
            self.assertEqual(row["status"], "delivered")


if __name__ == "__main__":
    unittest.main(verbosity=2)
