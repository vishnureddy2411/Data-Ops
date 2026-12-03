"""Database transaction handling for local SQLite and shared PostgreSQL."""

import os
import sqlite3
from contextlib import contextmanager
from pathlib import Path

ROOT = Path(__file__).parent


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
        else:
            self.connection.executescript(scripts)


@contextmanager
def database():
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
            yield Database(connection, bool(url))
    finally:
        connection.close()
