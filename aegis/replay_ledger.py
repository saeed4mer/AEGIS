"""Persist replay observations and publish whole read manifests in SQLite transactions."""

from contextlib import contextmanager
from datetime import UTC, datetime
import sqlite3
from uuid import uuid4

from aegis.m2.store import json_bytes, parse_json
from aegis.recovery import digest


def now():
    return datetime.now(UTC).isoformat()


class ReplayLedger:
    def __init__(self, connection):
        self.db = connection
        self.db.executescript("""
            CREATE TABLE IF NOT EXISTS attempts (
                id TEXT PRIMARY KEY, plan TEXT NOT NULL, started TEXT NOT NULL,
                finished TEXT, status TEXT NOT NULL, reason TEXT, retry_of TEXT REFERENCES attempts(id)
            );
            CREATE TABLE IF NOT EXISTS observations (
                id INTEGER PRIMARY KEY, attempt TEXT NOT NULL REFERENCES attempts(id),
                seq INTEGER NOT NULL, revision TEXT, payload TEXT NOT NULL,
                role TEXT, status TEXT NOT NULL, details TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS reports (
                id TEXT PRIMARY KEY, plan TEXT NOT NULL, kind TEXT NOT NULL,
                created TEXT NOT NULL, body TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS manifests (id TEXT PRIMARY KEY, body TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS activations (
                serial INTEGER PRIMARY KEY, manifest TEXT NOT NULL REFERENCES manifests(id),
                previous TEXT REFERENCES manifests(id), action TEXT NOT NULL, operator TEXT NOT NULL,
                activated TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS active (
                singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
                serial INTEGER NOT NULL REFERENCES activations(serial)
            );
        """)

    def begin(self, plan_id):
        attempt = str(uuid4())
        with self.db:
            previous = self.db.execute("SELECT id FROM attempts WHERE plan = ? ORDER BY rowid DESC LIMIT 1",
                                       (plan_id,)).fetchone()
            self.db.execute("UPDATE attempts SET status = 'UNCERTAIN', finished = ?, reason = ? "
                            "WHERE plan = ? AND status = 'RUNNING'",
                            (now(), "Process exited without a final ledger update", plan_id))
            self.db.execute("INSERT INTO attempts (id, plan, started, status, retry_of) VALUES (?, ?, ?, ?, ?)",
                            (attempt, plan_id, now(), "RUNNING", previous[0] if previous else None))
        return attempt

    def observe(self, attempt, unit, role, status, details):
        with self.db:
            self.db.execute("INSERT INTO observations (attempt, seq, revision, payload, role, status, details) "
                            "VALUES (?, ?, ?, ?, ?, ?, ?)", (attempt, unit.seq, unit.revision_id, unit.payload_sha256,
                             role, status, json_bytes(details).decode()))

    def finish(self, attempt, status, reason=None):
        with self.db:
            self.db.execute("UPDATE attempts SET finished = ?, status = ?, reason = ? WHERE id = ?",
                            (now(), status, reason, attempt))

    def record_report(self, body):
        body = {**body, "created_at": now()}
        report = {**body, "report_id": digest(body)}
        with self.db:
            self.db.execute("INSERT INTO reports VALUES (?, ?, ?, ?, ?)",
                            (report["report_id"], report["plan_id"], report["kind"], body["created_at"],
                             json_bytes(report).decode()))
        return report

    def report(self, report_id):
        row = self.db.execute("SELECT body, plan, kind, created FROM reports WHERE id = ?", (report_id,)).fetchone()
        if row is None:
            raise ValueError("Unknown recovery report")
        report = parse_json(row[0].encode())
        if (report.pop("report_id", None) != report_id or digest(report) != report_id
                or row[1:] != (report["plan_id"], report["kind"], report["created_at"])):
            raise ValueError("Recovery report content differs from its identity")
        return {**report, "report_id": report_id}

    def latest_report(self, plan, kind):
        row = self.db.execute("SELECT id FROM reports WHERE plan = ? AND kind = ? ORDER BY rowid DESC LIMIT 1",
                              (plan, kind)).fetchone()
        return row[0] if row else None

    def active(self):
        row = self.db.execute("SELECT m.id, m.body, a.previous FROM active p LEFT JOIN activations a ON p.serial = a.serial "
                              "LEFT JOIN manifests m ON a.manifest = m.id").fetchone()
        return {"manifest": self.decode_manifest(row[0], row[1]), "previous_manifest_id": row[2]} if row else None

    def manifest(self, manifest_id):
        row = self.db.execute("SELECT body FROM manifests WHERE id = ?", (manifest_id,)).fetchone()
        if row is None:
            raise ValueError("Unknown previously approved manifest")
        return self.decode_manifest(manifest_id, row[0])

    @staticmethod
    def decode_manifest(manifest_id, body):
        if not manifest_id or not body:
            raise ValueError("Broken active manifest reference")
        manifest = parse_json(body.encode())
        if manifest.pop("manifest_id", None) != manifest_id or digest(manifest) != manifest_id:
            raise ValueError("Manifest content differs from its identity")
        return {**manifest, "manifest_id": manifest_id}

    def activate(self, manifest, operator, action):
        if not operator.strip():
            raise ValueError("Provide an operator identity")
        identifier = manifest["manifest_id"]
        try:
            self.db.execute("BEGIN IMMEDIATE")
            active = self.active()
            previous = active["manifest"]["manifest_id"] if active else None
            if previous == identifier:
                raise ValueError("This manifest is already active")
            if action == "rollback" and (active is None or active["previous_manifest_id"] != identifier):
                raise ValueError("The target is no longer the previous approved manifest")
            self.db.execute("INSERT OR IGNORE INTO manifests VALUES (?, ?)",
                            (identifier, json_bytes(manifest).decode()))
            if self.manifest(identifier) != manifest:
                raise ValueError("Manifest identity collision")
            serial = self.db.execute("INSERT INTO activations (manifest, previous, action, operator, activated) "
                                     "VALUES (?, ?, ?, ?, ?)", (identifier, previous, action, operator, now())).lastrowid
            self.db.execute("INSERT INTO active VALUES (1, ?) ON CONFLICT(singleton) DO UPDATE SET serial=excluded.serial",
                            (serial,))
            self.db.commit()
        except BaseException:
            self.db.rollback()
            raise


@contextmanager
def open_ledger(path):
    db = sqlite3.connect(path)
    try:
        db.execute("PRAGMA foreign_keys = ON")
        db.execute("PRAGMA synchronous = FULL")
        yield ReplayLedger(db)
    finally:
        db.close()
