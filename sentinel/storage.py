"""Database transaction handling for local SQLite and shared PostgreSQL."""

import os
import sqlite3
from contextlib import contextmanager
from pathlib import Path

from psycopg.rows import dict_row
from psycopg_pool import ConnectionPool

_active_pool = None

ROOT = Path(__file__).parent
TENANT_TABLES = (
    "incidents", "evidence", "lineage", "actions", "audit", "incident_analyses",
    "incident_memory", "notification_outbox", "memory_vectors", "action_requests", "ai_request_budget", "request_rate",
    "incident_redactions",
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
def server_pool():
    """Use a bounded pool for the API lifespan. Standalone jobs connect directly."""
    global _active_pool
    url = os.getenv("SENTINEL_DATABASE_URL")
    if not url:
        yield
        return
    if _active_pool is not None:
        raise RuntimeError("Database pool already started in this process")
    maximum = int(os.getenv("SENTINEL_DB_POOL_SIZE", "8"))
    wait = float(os.getenv("SENTINEL_DB_POOL_WAIT_SECONDS", "3"))
    if not 1 <= maximum <= 64 or not 0 < wait <= 30:
        raise ValueError("Invalid database pool size or wait time")
    with ConnectionPool(
        conninfo=url, min_size=1, max_size=maximum, max_waiting=maximum * 2,
        timeout=wait, kwargs={"row_factory": dict_row, "connect_timeout": 5},
        check=ConnectionPool.check_connection, open=False,
    ) as pool:
        pool.wait(timeout=15)
        _active_pool = (url, pool)
        try:
            yield
        finally:
            _active_pool = None


@contextmanager
def postgres_connection(url):
    import psycopg

    existing = _active_pool
    if existing and existing[0] == url:
        with existing[1].connection() as connection:
            yield connection
    else:
        with psycopg.connect(url, row_factory=dict_row, connect_timeout=10) as connection:
            yield connection


def statement_timeout_ms():
    timeout = int(os.getenv("SENTINEL_DB_STATEMENT_TIMEOUT_MS", "0"))
    if not 0 <= timeout <= 300_000:
        raise ValueError("SENTINEL_DB_STATEMENT_TIMEOUT_MS must be between 0 and 300000")
    return timeout


@contextmanager
def database(tenant=None, *, system=False):
    url = os.getenv("SENTINEL_DATABASE_URL")
    if url:
        with postgres_connection(url) as connection:
            connection.execute("SELECT set_config('sentinel.tenant', %s, true), "
                               "set_config('sentinel.system', %s, true)",
                               (tenant or "", "on" if system else "off"))
            if not system and (timeout := statement_timeout_ms()):
                connection.execute("SELECT set_config('statement_timeout', %s, true)", (str(timeout),))
            yield Database(connection, True)
        return

    connection = sqlite3.connect(os.getenv("SENTINEL_DB", "sentinel.db"), timeout=10)
    connection.row_factory = sqlite3.Row
    try:
        connection.execute("PRAGMA foreign_keys = ON")
        with connection:
            yield Database(connection, False)
    finally:
        connection.close()
