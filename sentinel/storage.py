"""Database transaction handling for local SQLite and shared PostgreSQL."""

import os
import sqlite3
from contextlib import contextmanager
from pathlib import Path

ROOT = Path(__file__).parent
TENANT_TABLES = (
    "incidents", "evidence", "lineage", "actions", "audit", "incident_analyses",
    "incident_memory", "notification_outbox", "memory_vectors", "action_requests", "ai_request_budget", "request_rate",
)


class Database:
    def __init__(self, connection, postgres):
        self.connection = connection
        self.postgres = postgres

    def execute(self, statement, parameters=()):
        if self.postgres and parameters:
            return self.connection.execute(statement.replace("?", "%s"), parameters)
        if self.postgres:
            return self.connection.execute(statement)
        return self.connection.execute(statement, parameters)

    def executemany(self, statement, records):
        if self.postgres:
            with self.connection.cursor() as cursor:
                cursor.executemany(statement.replace("?", "%s"), records)
        else:
            self.connection.executemany(statement, records)

    def lock(self, tenant):
        if self.postgres:
            self.execute("SELECT pg_advisory_xact_lock(hashtextextended(?, 10319))", (tenant,))
        else:
            self.execute("BEGIN IMMEDIATE")

    def migrate(self):
        engine = "postgres" if self.postgres else "sqlite"
        scripts = (ROOT / "schema.sql").read_text() + "\n" + (ROOT / f"audit-{engine}.sql").read_text()
        if self.postgres:
            self.execute("SELECT pg_advisory_xact_lock(6285018177184)")
            self.execute(scripts)
            self.enable_tenant_policies()
        else:
            self.connection.executescript(scripts)


    def enable_tenant_policies(self):
        from psycopg import sql

        predicate = sql.SQL("""(
            tenant = nullif(current_setting('sentinel.tenant', true), '')
            OR current_setting('sentinel.system', true) = 'on'
        )""")
        for table in TENANT_TABLES:
            state = self.execute(
                """SELECT c.relrowsecurity,c.relforcerowsecurity,
                          EXISTS (SELECT 1 FROM pg_policy p
                                  WHERE p.polrelid=c.oid AND p.polname='sentinel_tenant') AS has_policy
                   FROM pg_class c WHERE c.oid=to_regclass(?)""", (table,),
            ).fetchone()
            identifier = sql.Identifier(table)
            if not state["has_policy"]:
                self.connection.execute(
                    sql.SQL("CREATE POLICY sentinel_tenant ON {} USING {} WITH CHECK {}")
                    .format(identifier, predicate, predicate)
                )
            if not state["relrowsecurity"]:
                self.connection.execute(sql.SQL("ALTER TABLE {} ENABLE ROW LEVEL SECURITY").format(identifier))
            if not state["relforcerowsecurity"]:
                self.connection.execute(sql.SQL("ALTER TABLE {} FORCE ROW LEVEL SECURITY").format(identifier))


@contextmanager
def database(tenant=None, *, system=False):
    url = os.getenv("SENTINEL_DATABASE_URL")
    if url:
        import psycopg
        from psycopg.rows import dict_row

        connection = psycopg.connect(url, row_factory=dict_row, connect_timeout=10)
    else:
        connection = sqlite3.connect(os.getenv("SENTINEL_DB", "sentinel.db"), timeout=10)
        connection.row_factory = sqlite3.Row
        connection.execute("PRAGMA foreign_keys = ON")
    try:
        with connection:
            if url:
                connection.execute("SELECT set_config('sentinel.tenant', %s, true), "
                                   "set_config('sentinel.system', %s, true)",
                                   (tenant or "", "on" if system else "off"))
            yield Database(connection, bool(url))
    finally:
        connection.close()
