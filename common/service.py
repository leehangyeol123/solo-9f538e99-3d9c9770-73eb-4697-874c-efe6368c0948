"""Core alerting logic: event ingestion, silences and the notification outbox."""
from __future__ import annotations

import sqlite3
import time
from typing import Any, Callable, Optional

from .db import transaction

VALID_KINDS = ("firing", "recovery")


class Reject(Exception):
    """A request that violates the ordering/idempotency rules (HTTP 409)."""

    def __init__(self, code: str, message: str):
        super().__init__(message)
        self.code = code
        self.message = message


# --------------------------------------------------------------------------- #
# Validation
# --------------------------------------------------------------------------- #
def validate_event(payload: Any) -> dict:
    if not isinstance(payload, dict):
        raise Reject("invalid_payload", "event body must be a JSON object")
    fingerprint = payload.get("fingerprint")
    if not isinstance(fingerprint, str) or not fingerprint.strip():
        raise Reject("invalid_payload", "fingerprint must be a non-empty string")
    seq = payload.get("seq")
    if isinstance(seq, bool) or not isinstance(seq, int) or seq < 0:
        raise Reject("invalid_payload", "seq must be a non-negative integer")
    kind = payload.get("kind")
    if kind not in VALID_KINDS:
        raise Reject("invalid_payload", "kind must be 'firing' or 'recovery'")
    summary = payload.get("summary")
    if not isinstance(summary, str) or not summary.strip():
        raise Reject("invalid_payload", "summary must be a non-empty string")
    return {"fingerprint": fingerprint, "seq": seq, "kind": kind, "summary": summary}


def notification_no(fingerprint: str, round_no: int, kind: str) -> str:
    # Stable and human-readable: retries reuse the exact same number, and the
    # unique index on (fingerprint, round, kind) guarantees global uniqueness.
    return f"{fingerprint}#r{round_no}:{kind}"


# --------------------------------------------------------------------------- #
# Event ingestion
# --------------------------------------------------------------------------- #
def ingest_event(conn: sqlite3.Connection, payload: dict, now: Optional[float] = None) -> dict:
    """Apply one trigger/recovery event.

    Returns a result dictionary. Raises Reject for stale/conflicting events.
    Same (fingerprint, seq, body) replays the original result; same seq with a
    different body is rejected; an older seq can never rewrite current state.
    """
    event = validate_event(payload)
    now = time.time() if now is None else now
    fp, seq, kind, summary = event["fingerprint"], event["seq"], event["kind"], event["summary"]

    with transaction(conn):
        existing = conn.execute(
            "SELECT kind, summary FROM events WHERE fingerprint=? AND seq=?", (fp, seq)
        ).fetchone()
        if existing is not None:
            if existing["kind"] != kind or existing["summary"] != summary:
                raise Reject(
                    "conflicting_event",
                    f"event {fp} seq={seq} was already recorded with a different body",
                )
            # Identical retry: the original application stands, no state change.
            return {"result": "duplicate_replayed", "event": event, "alert": _get_alert(conn, fp)}

        alert_row = conn.execute(
            "SELECT * FROM alerts WHERE fingerprint=?", (fp,)
        ).fetchone()

        if alert_row is None:
            if kind == "recovery":
                raise Reject("stale_event", "recovery event has no active alert")
            round_no = 1
            conn.execute(
                "INSERT INTO alerts(fingerprint, current_seq, status, summary, round, "
                "last_event_at, updated_at) VALUES (?,?, 'firing', ?, ?, ?, ?)",
                (fp, seq, summary, round_no, now, now),
            )
        else:
            if seq <= alert_row["current_seq"]:
                raise Reject(
                    "stale_event",
                    f"seq={seq} is not newer than current seq={alert_row['current_seq']}",
                )
            if kind == "firing":
                if alert_row["status"] == "recovered":
                    # Re-trigger after recovery starts a brand-new round.
                    round_no = alert_row["round"] + 1
                    conn.execute(
                        "UPDATE alerts SET status='firing', round=?, summary=?, "
                        "current_seq=?, last_event_at=?, updated_at=? WHERE fingerprint=?",
                        (round_no, summary, seq, now, now, fp),
                    )
                else:
                    # Newer trigger while still firing: same round, text refresh only.
                    round_no = alert_row["round"]
                    conn.execute(
                        "UPDATE alerts SET summary=?, current_seq=?, last_event_at=?, "
                        "updated_at=? WHERE fingerprint=?",
                        (summary, seq, now, now, fp),
                    )
            else:  # recovery
                round_no = alert_row["round"]
                conn.execute(
                    "UPDATE alerts SET status='recovered', summary=?, current_seq=?, "
                    "last_event_at=?, updated_at=? WHERE fingerprint=?",
                    (summary, seq, now, now, fp),
                )

        conn.execute(
            "INSERT INTO events(fingerprint, seq, kind, summary, received_at) "
            "VALUES (?,?,?,?,?)",
            (fp, seq, kind, summary, now),
        )

        notifications = _apply_notification_policy(conn, fp, round_no, kind, summary, now)
        alert = _get_alert(conn, fp)

    return {
        "result": "accepted",
        "event": event,
        "alert": alert,
        "notifications_enqueued": notifications,
    }


def _silence_active(conn: sqlite3.Connection, now: float) -> bool:
    row = conn.execute("SELECT until_ts FROM silences WHERE id=1").fetchone()
    return row is not None and row["until_ts"] > now


def _enqueue_notification(
    conn: sqlite3.Connection, fp: str, round_no: int, kind: str, summary: str, now: float
) -> bool:
    """Insert an outbox row. Returns False if an identical one already exists."""
    no = notification_no(fp, round_no, kind)
    cur = conn.execute(
        "INSERT OR IGNORE INTO notifications(notification_no, fingerprint, round, kind, "
        "summary, status, next_retry_at, enqueued_at) VALUES (?,?,?,?,?, 'pending', ?, ?)",
        (no, fp, round_no, kind, summary, now, now),
    )
    return cur.rowcount > 0


def _apply_notification_policy(
    conn: sqlite3.Connection, fp: str, round_no: int, kind: str, summary: str, now: float
) -> list[dict]:
    """Decide which notifications a newly applied event produces."""
    enqueued: list[dict] = []
    silenced = _silence_active(conn, now)

    if kind == "firing":
        # During a silence a new trigger only updates the alert; it is parked in
        # the outbox later when the silence expires (see sweep_silences).
        if not silenced:
            if _enqueue_notification(conn, fp, round_no, "firing", summary, now):
                enqueued.append(
                    {"notification_no": notification_no(fp, round_no, "firing"),
                     "kind": "firing"}
                )
    else:  # recovery
        # If the fault was ever announced (a firing notification exists for this
        # round, even if delivery is still pending), its recovery MUST be sent —
        # silence does not suppress it. The outbox worker preserves order.
        firing_row = conn.execute(
            "SELECT 1 FROM notifications WHERE fingerprint=? AND round=? AND kind='firing'",
            (fp, round_no),
        ).fetchone()
        if firing_row is not None:
            if _enqueue_notification(conn, fp, round_no, "recovery", summary, now):
                enqueued.append(
                    {"notification_no": notification_no(fp, round_no, "recovery"),
                     "kind": "recovery"}
                )
    return enqueued


def _get_alert(conn: sqlite3.Connection, fp: str) -> Optional[dict]:
    row = conn.execute("SELECT * FROM alerts WHERE fingerprint=?", (fp,)).fetchone()
    return dict(row) if row else None


# --------------------------------------------------------------------------- #
# Silence management
# --------------------------------------------------------------------------- #
def set_silence(
    conn: sqlite3.Connection, until_ts: float, reason: str, now: Optional[float] = None
) -> dict:
    now = time.time() if now is None else now
    with transaction(conn):
        conn.execute(
            "INSERT INTO silences(id, until_ts, reason, updated_at) VALUES (1, ?, ?, ?) "
            "ON CONFLICT(id) DO UPDATE SET until_ts=excluded.until_ts, "
            "reason=excluded.reason, updated_at=excluded.updated_at",
            (until_ts, reason, now),
        )
    return get_silence(conn, now)


def clear_silence(conn: sqlite3.Connection, now: Optional[float] = None) -> dict:
    now = time.time() if now is None else now
    with transaction(conn):
        conn.execute("DELETE FROM silences WHERE id=1")
    return {"active": False, "until_ts": None, "reason": None, "now": now}


def get_silence(conn: sqlite3.Connection, now: Optional[float] = None) -> dict:
    now = time.time() if now is None else now
    row = conn.execute("SELECT * FROM silences WHERE id=1").fetchone()
    if row is None or row["until_ts"] <= now:
        return {"active": False, "until_ts": None, "reason": None, "now": now}
    return {
        "active": True,
        "until_ts": row["until_ts"],
        "reason": row["reason"],
        "now": now,
        "remaining_seconds": round(row["until_ts"] - now, 3),
    }


def sweep_silences(conn: sqlite3.Connection, now: Optional[float] = None) -> list[dict]:
    """Expire silences: re-issue parked firing notifications.

    When the silence window ends, every alert that is *still firing* and whose
    current round was never announced gets its firing notification enqueued.
    Alerts that already recovered stay silent for that round.
    """
    now = time.time() if now is None else now
    released: list[dict] = []
    with transaction(conn):
        if _silence_active(conn, now):
            return released
        rows = conn.execute(
            "SELECT a.fingerprint, a.round, a.summary FROM alerts a "
            "WHERE a.status='firing'"
        ).fetchall()
        for row in rows:
            exists = conn.execute(
                "SELECT 1 FROM notifications WHERE fingerprint=? AND round=? AND kind='firing'",
                (row["fingerprint"], row["round"]),
            ).fetchone()
            if exists is None:
                if _enqueue_notification(
                    conn, row["fingerprint"], row["round"], "firing", row["summary"], now
                ):
                    released.append(
                        {"fingerprint": row["fingerprint"], "round": row["round"]}
                    )
    return released


# --------------------------------------------------------------------------- #
# Reads
# --------------------------------------------------------------------------- #
def list_alerts(conn: sqlite3.Connection) -> list[dict]:
    rows = conn.execute(
        """
        SELECT a.*,
               fn.status AS firing_notify_status,
               fn.notification_no AS firing_notification_no,
               rn.status AS recovery_notify_status,
               rn.notification_no AS recovery_notification_no
        FROM alerts a
        LEFT JOIN notifications fn
            ON fn.fingerprint=a.fingerprint AND fn.round=a.round AND fn.kind='firing'
        LEFT JOIN notifications rn
            ON rn.fingerprint=a.fingerprint AND rn.round=a.round AND rn.kind='recovery'
        ORDER BY a.updated_at DESC
        """
    ).fetchall()
    return [dict(r) for r in rows]


def list_notifications(conn: sqlite3.Connection, limit: int = 200) -> list[dict]:
    rows = conn.execute(
        "SELECT * FROM notifications ORDER BY id DESC LIMIT ?", (limit,)
    ).fetchall()
    return [dict(r) for r in rows]


def list_events(conn: sqlite3.Connection, fingerprint: str, limit: int = 100) -> list[dict]:
    rows = conn.execute(
        "SELECT * FROM events WHERE fingerprint=? ORDER BY seq DESC LIMIT ?",
        (fingerprint, limit),
    ).fetchall()
    return [dict(r) for r in rows]


# --------------------------------------------------------------------------- #
# Outbox delivery worker
# --------------------------------------------------------------------------- #
SendFunc = Callable[[dict], tuple[bool, Optional[str]]]

# Delivery-lease tuning. A worker owns a claimed row for at most this long; if
# it dies or times out, another worker (or the same one after a restart) can
# reclaim the row and retry with the *same* notification_no.
DEFAULT_LEASE_SECONDS = 10.0


def _backoff_seconds(attempts: int) -> float:
    return min(float(attempts), 30.0)


def _notification_payload(row: sqlite3.Row) -> dict:
    return {
        "notification_no": row["notification_no"],
        "fingerprint": row["fingerprint"],
        "round": row["round"],
        "kind": row["kind"],
        "summary": row["summary"],
    }


def _reclaim_expired_leases(conn: sqlite3.Connection, now: float) -> int:
    """Return rows whose lease expired to the retry queue.

    The row keeps its notification_no and attempt counter, so the retry is the
    same logical notification and the notifier's per-number dedup still
    applies. If the previous owner's send is in fact still in flight, both
    attempts may reach the notifier, which stores exactly one.
    """
    cur = conn.execute(
        "UPDATE notifications SET status='pending', next_retry_at=?, "
        "lease_owner=NULL, lease_expires_at=NULL, in_transit_at=NULL "
        "WHERE status='in_transit' AND lease_expires_at IS NOT NULL "
        "AND lease_expires_at<=?",
        (now, now),
    )
    return cur.rowcount


def release_leases(
    conn: sqlite3.Connection, worker_id: str, now: Optional[float] = None
) -> int:
    """Hand a stopping worker's in-flight rows back for immediate retry.

    The token is left untouched; clearing lease_owner is enough to fence any
    late response from that worker (its fencing predicate requires both the
    owner and the token to match).
    """
    now = time.time() if now is None else now
    with transaction(conn):
        cur = conn.execute(
            "UPDATE notifications SET status='pending', next_retry_at=?, "
            "lease_owner=NULL, lease_expires_at=NULL, in_transit_at=NULL "
            "WHERE status='in_transit' AND lease_owner=?",
            (now, worker_id),
        )
        return cur.rowcount


def _claim_next(
    conn: sqlite3.Connection, worker_id: str, now: float, lease_seconds: float
) -> Optional[dict]:
    """Atomically pick and lease the next deliverable row.

    The candidate query returns only *head-of-line* rows: a row qualifies only
    when no earlier notification of the same fingerprint is still undelivered.
    A blocked head therefore hides its own fingerprint's later rows without
    hiding other fingerprints — a stuck recovery of A cannot stall a due
    notification of B.

    Leasing is fenced: each claim increments lease_token. A result may only be
    written back by the owner holding the current token and an unexpired lease.
    """
    candidates = conn.execute(
        """
        SELECT n.* FROM notifications n
        WHERE n.status='pending' AND n.next_retry_at<=?
          AND NOT EXISTS (
              SELECT 1 FROM notifications p
              WHERE p.fingerprint=n.fingerprint AND p.id<n.id
                AND p.status!='delivered'
          )
        ORDER BY n.id
        LIMIT 100
        """,
        (now,),
    ).fetchall()
    for row in candidates:
        cur = conn.execute(
            "UPDATE notifications SET status='in_transit', attempts=attempts+1, "
            "lease_owner=?, lease_token=lease_token+1, lease_expires_at=?, "
            "in_transit_at=?, last_error=NULL "
            "WHERE id=? AND status='pending'",
            (worker_id, now + lease_seconds, now, row["id"]),
        )
        if cur.rowcount != 1:
            # Lost the race against another worker's claim; never send a row
            # we do not own.
            continue
        claimed = conn.execute(
            "SELECT * FROM notifications WHERE id=?", (row["id"],)
        ).fetchone()
        return dict(claimed)
    return None


def _finish(
    conn: sqlite3.Connection,
    claimed: dict,
    worker_id: str,
    ok: bool,
    error: Optional[str],
    now: float,
) -> Optional[dict]:
    """Record a delivery result, fenced against stale/expired ownership.

    Returns None when this worker no longer owns the row (lease expired and was
    reclaimed, or another worker bumped the token). The late result is then
    discarded so it can never overwrite a newer outcome.
    """
    cur = conn.execute(
        "UPDATE notifications SET status='delivered', delivered_at=?, last_error=NULL, "
        "lease_owner=NULL, lease_expires_at=NULL, in_transit_at=NULL "
        "WHERE id=? AND status='in_transit' AND lease_token=? AND lease_owner=?",
        (now, claimed["id"], claimed["lease_token"], worker_id),
    ) if ok else conn.execute(
        "UPDATE notifications SET status='pending', next_retry_at=?, last_error=?, "
        "lease_owner=NULL, lease_expires_at=NULL, in_transit_at=NULL "
        "WHERE id=? AND status='in_transit' AND lease_token=? AND lease_owner=?",
        (now + _backoff_seconds(claimed["attempts"]), error,
         claimed["id"], claimed["lease_token"], worker_id),
    )
    if cur.rowcount == 0:
        return {"notification_no": claimed["notification_no"], "stale_result": True}
    if ok:
        return {"notification_no": claimed["notification_no"], "delivered": True}
    return {
        "notification_no": claimed["notification_no"],
        "delivered": False,
        "error": error,
    }


def dispatch_pending(
    conn: sqlite3.Connection,
    send: SendFunc,
    now: Optional[float] = None,
    *,
    worker_id: Optional[str] = None,
    lease_seconds: float = DEFAULT_LEASE_SECONDS,
    max_batch: int = 100,
) -> list[dict]:
    """Deliver due outbox rows, preserving per-fingerprint ordering.

    * Every pending fingerprint may make progress independently: a blocked
      head-of-line row only parks its own fingerprint, never the whole queue.
    * Within one fingerprint, a row is only sent when every earlier row has
      been delivered. Unacknowledged predecessors can therefore never be
      overtaken by later firings/recoveries.
    * A row is leased to exactly one worker (lease_owner + lease_token). If the
      send times out, the worker stops, or the process dies, the lease expires
      and any worker can retry the same notification_no. Lost receipts remain
      deduplicated by notification_no on the notifier side.
    * Results are written with a fencing predicate, so a late response from an
      expired lease is discarded instead of overwriting a newer result.

    Network I/O happens outside write transactions so ingestion never blocks on
    the wire.
    """
    explicit_now = now is not None
    now = time.time() if now is None else now
    worker_id = worker_id or f"worker-{time.monotonic_ns():x}"
    results: list[dict] = []

    for _ in range(max_batch):
        # Re-read the clock each iteration: a batch may include slow sends and
        # a stale timestamp would mint already-expired leases. When the caller
        # supplies `now` (deterministic tests), keep it fixed.
        tick = now if explicit_now else time.time()
        with transaction(conn):
            _reclaim_expired_leases(conn, tick)
            claimed = _claim_next(conn, worker_id, tick, lease_seconds)
        if claimed is None:
            break

        payload = _notification_payload(claimed)
        # Outside the transaction: a slow notifier can not block ingestion.
        ok, error = send(payload)

        with transaction(conn):
            outcome = _finish(conn, claimed, worker_id, ok, error, time.time())
        if outcome is not None:
            results.append(outcome)
    return results
