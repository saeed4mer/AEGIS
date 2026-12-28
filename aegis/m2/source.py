"""PostgreSQL access. Verification does not import this module."""

from contextlib import closing
from dataclasses import dataclass, field
from datetime import timezone
import json
from pathlib import Path

import psycopg2
from psycopg2 import sql
from psycopg2.extras import RealDictCursor

from .store import Identity


DATABASE = "aegis_m2"
ROLES = ("aegis_admin", "aegis_writer", "aegis_auditor", "aegis_reader")


@dataclass(frozen=True)
class Source:
    port: int
    passwords: dict = field(repr=False)

    @classmethod
    def from_credentials(cls, path):
        return cls(**json.loads(Path(path).read_text(encoding="utf-8")))

    def connect(self, role, database=DATABASE):
        user = f"aegis_{role}"
        return psycopg2.connect(host="127.0.0.1", port=self.port, dbname=database,
                                user=user, password=self.passwords[user], connect_timeout=3)

    def install(self, source_id):
        with closing(self.connect("admin", "postgres")) as connection:
            connection.autocommit = True
            with connection.cursor() as cursor:
                cursor.execute("CREATE ROLE aegis_owner NOLOGIN")
                for role in ROLES[1:]:
                    cursor.execute(sql.SQL("CREATE ROLE {} LOGIN PASSWORD %s").format(sql.Identifier(role)),
                                   (self.passwords[role],))
                cursor.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(DATABASE)))

        with closing(self.connect("admin")) as connection, connection, connection.cursor() as cursor:
            cursor.execute("REVOKE CONNECT, TEMPORARY ON DATABASE aegis_m2 FROM PUBLIC")
            cursor.execute("GRANT CONNECT ON DATABASE aegis_m2 TO aegis_writer, aegis_auditor, aegis_reader")
            cursor.execute("GRANT CREATE ON DATABASE aegis_m2 TO aegis_owner")
            cursor.execute("SET LOCAL ROLE aegis_owner")
            cursor.execute(Path(__file__).with_name("schema.sql").read_text(encoding="utf-8"))
            cursor.execute("INSERT INTO business.source (source_id) VALUES (%s)", (str(source_id),))

    def create_run(self, run_id):
        with closing(self.connect("admin")) as connection, connection, connection.cursor() as cursor:
            cursor.execute("INSERT INTO business.run_counter (run_id) VALUES (%s)", (str(run_id),))
            cursor.execute("SELECT source_id FROM business.source")
            return Identity(cursor.fetchone()[0], str(run_id))

    def write(self, run_id, request_id, revision_id, invoice_id, gross, line_nets, tax):
        with closing(self.connect("writer")) as connection, connection, connection.cursor() as cursor:
            return write_invoice(cursor, run_id, request_id, revision_id, invoice_id, gross, line_nets, tax)

    def read_outbox(self, identity):
        with closing(self.connect("auditor")) as connection:
            connection.set_session(readonly=True, isolation_level="REPEATABLE READ")
            with connection, connection.cursor(cursor_factory=RealDictCursor) as cursor:
                head = run_head(cursor, identity)
                cursor.execute("""
                    SELECT seq, request_id, revision_id, invoice_id, gross, line_nets, tax, schema_version, recorded_at
                    FROM audit.outbox WHERE run_id = %s ORDER BY seq
                """, (identity.run_id,))
                records = []
                for row in cursor:
                    record = dict(row)
                    record["recorded_at"] = row["recorded_at"].astimezone(timezone.utc).isoformat()
                    records.append(record)
                return head, records

    def read_business(self, identity, cut):
        """Build actual rows from the three business tables using a stable read snapshot."""
        if type(cut) is not int or cut < 0:
            raise ValueError("Expected a nonnegative integer cut")
        with closing(self.connect("reader")) as connection:
            connection.set_session(readonly=True, isolation_level="REPEATABLE READ")
            with connection, connection.cursor(cursor_factory=RealDictCursor) as cursor:
                if cut > run_head(cursor, identity):
                    raise ValueError("Recovery cut exceeds the committed source head")
                rows = {}
                for role, fields in {
                    "headers": "SELECT invoice_id AS id, gross FROM latest ORDER BY id",
                    "lines": """SELECT invoice_id AS id, line, net FROM latest
                              JOIN business.invoice_line USING (run_id, seq) ORDER BY id, line""",
                    "tax": """SELECT invoice_id AS id, tax FROM latest
                            JOIN business.invoice_tax USING (run_id, seq) ORDER BY id""",
                }.items():
                    cursor.execute("""
                        WITH latest AS (
                            SELECT DISTINCT ON (invoice_id) * FROM business.invoice_header
                            WHERE run_id = %s AND seq <= %s ORDER BY invoice_id, seq DESC
                        )
                    """ + fields, (identity.run_id, cut))
                    rows[role] = [dict(row) for row in cursor]
                return rows


def run_head(cursor, identity):
    cursor.execute("SELECT source_id, last_seq FROM business.run_cut WHERE run_id = %s", (identity.run_id,))
    run = cursor.fetchone()
    if run is None or run["source_id"] != identity.source_id:
        raise ValueError("Run or source identity does not match PostgreSQL")
    return run["last_seq"]


def write_invoice(cursor, run_id, request_id, revision_id, invoice_id, gross, line_nets, tax):
    cursor.execute("SELECT * FROM business.write_invoice(%s, %s, %s, %s, %s, %s::bigint[], %s)",
                   (str(run_id), str(request_id), str(revision_id), invoice_id, gross, list(line_nets), tax))
    return cursor.fetchone()
