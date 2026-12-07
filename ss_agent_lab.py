"""supersuper agent: isolated queue proof. No network or arbitrary commands."""
import hashlib
import json
import sqlite3
from contextlib import contextmanager
from pathlib import Path
from uuid import uuid4


def packed(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def digest(value):
    return hashlib.sha256(packed(value).encode()).hexdigest()


RUNNER = "synthetic-sum/v1"
CHECKER = "exact-sum/v1"


class Queue:
    def __init__(self, path):
        self.path = path
        with self.tx() as db:
            db.execute("""CREATE TABLE IF NOT EXISTS jobs(
                id TEXT PRIMARY KEY, spec TEXT NOT NULL, state TEXT NOT NULL,
                tries INTEGER NOT NULL DEFAULT 0, node TEXT, attempt TEXT,
                expires INTEGER, result TEXT)""")
            db.execute("""CREATE TABLE IF NOT EXISTS tickets(
                source TEXT PRIMARY KEY, job TEXT NOT NULL REFERENCES jobs(id))""")
            db.execute("""CREATE TABLE IF NOT EXISTS events(
                seq INTEGER PRIMARY KEY, job TEXT NOT NULL, attempt TEXT,
                event TEXT NOT NULL, at INTEGER NOT NULL)""")

    @contextmanager
    def tx(self):
        db = sqlite3.connect(self.path, timeout=10)
        db.row_factory = sqlite3.Row
        try:
            db.execute("PRAGMA foreign_keys=ON")
            db.execute("BEGIN IMMEDIATE")
            yield db
            db.commit()
        finally:
            db.close()

    @staticmethod
    def event(db, job, attempt, event, now):
        db.execute("INSERT INTO events(job,attempt,event,at) VALUES (?,?,?,?)",
                   (job, attempt, event, now))

    def register(self, source, revision, values, now=0):
        if not source or not revision or type(values) is not list or not values or \
                any(type(v) is not int or abs(v) > 10**9 for v in values) or len(values) > 10000:
            raise ValueError("only bounded synthetic sum fixtures are allowed")
        spec = dict(revision=revision, input_sha256=digest(values),
                    runner=RUNNER, checker=CHECKER, values=values)
        job = digest(spec)
        with self.tx() as db:
            prior = db.execute("SELECT job FROM tickets WHERE source=?", (source,)).fetchone()
            if prior and prior["job"] != job:
                raise ValueError("ticket revision already bound to different work")
            new = db.execute("INSERT OR IGNORE INTO jobs(id,spec,state) VALUES (?,?,'queued')",
                             (job, packed(spec))).rowcount
            db.execute("INSERT OR IGNORE INTO tickets VALUES (?,?)", (source, job))
            if new:
                self.event(db, job, None, "queued", now)
        return job

    def claim(self, node, capabilities, proved_until, now, ttl=20):
        if not node or ttl <= 0 or proved_until <= now or RUNNER not in capabilities:
            return None
        with self.tx() as db:
            expired = db.execute("SELECT id,attempt,tries FROM jobs WHERE state='leased' AND expires<=?",
                                 (now,)).fetchall()
            for row in expired:
                state = "queued" if row["tries"] < 2 else "blocked"
                db.execute("UPDATE jobs SET state=? WHERE id=?", (state, row["id"]))
                self.event(db, row["id"], row["attempt"], "expired:" + state, now)
            if db.execute("SELECT 1 FROM jobs WHERE state='leased' AND node=?", (node,)).fetchone():
                return None
            row = db.execute("SELECT id,spec FROM jobs WHERE state='queued' ORDER BY rowid LIMIT 1").fetchone()
            if row is None:
                return None
            attempt = uuid4().hex
            db.execute("""UPDATE jobs SET state='leased',tries=tries+1,node=?,attempt=?,expires=?
                          WHERE id=?""", (node, attempt, now + ttl, row["id"]))
            self.event(db, row["id"], attempt, "leased", now)
            return dict(job=row["id"], node=node, attempt=attempt, spec=json.loads(row["spec"]))

    def collect(self, receipt, now):
        with self.tx() as db:
            job, attempt, node = (receipt.get(k) for k in ("job", "attempt", "node"))
            row = db.execute("SELECT * FROM jobs WHERE id=?", (job,)).fetchone()
            spec = json.loads(row["spec"]) if row else {}
            status = "rejected-binding"
            if row and (row["attempt"], row["node"], spec["input_sha256"]) == (
                    attempt, node, receipt.get("input_sha256")):
                if row["state"] == "accepted" and row["result"] == packed(receipt):
                    return "already-accepted"
                if row["state"] != "leased" or row["expires"] <= now:
                    status = "rejected-stale"
                elif type(receipt.get("sum")) is not int or receipt["sum"] != sum(spec["values"]):
                    status = "rejected-result"
                    db.execute("UPDATE jobs SET state='blocked' WHERE id=?", (job,))
                else:
                    db.execute("UPDATE jobs SET state='accepted',result=? WHERE id=?",
                               (packed(receipt), job))
                    status = "accepted"
            self.event(db, job or "<unknown>", attempt, status, now)
            return status

    def states(self):
        with self.tx() as db:
            return {r["id"]: r["state"] for r in db.execute("SELECT id,state FROM jobs")}

    def events(self):
        with self.tx() as db:
            return [dict(r) for r in db.execute("SELECT * FROM events ORDER BY seq")]


def fixture_receipt(lease):
    return {**{k: lease[k] for k in ("job", "node", "attempt")},
            "input_sha256": lease["spec"]["input_sha256"],
            "sum": sum(lease["spec"]["values"])}


def demo(path):
    q = Queue(path)
    a = q.register("demo#1/a", "fixture-1", [1, 2, 3])
    b = q.register("demo#1/b", "fixture-1", [4, 5, 6])
    first = q.claim("sim-A", [RUNNER], 100, 0)
    lost = q.claim("sim-B", [RUNNER], 100, 0)
    received_a = q.collect(fixture_receipt(first), 1)
    replacement = Queue(path).claim("sim-A", [RUNNER], 100, 21)
    late_b = q.collect(fixture_receipt(lost), 22)
    received_b = q.collect(fixture_receipt(replacement), 22)
    assert [a, b] == [first["job"], replacement["job"]]
    assert (received_a, late_b, received_b) == ("accepted", "rejected-binding", "accepted")
    print(json.dumps({"workers": "simulated", "first_a": received_a, "late_b": late_b,
                      "retry_b": received_b, "states": q.states(), "events": q.events()}, indent=2))


if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser()
    parser.add_argument("new_db", type=Path)
    args = parser.parse_args()
    if args.new_db.exists():
        parser.error("choose a new disposable database path")
    demo(args.new_db)

