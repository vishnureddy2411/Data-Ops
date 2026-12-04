"""Apply Sentinel PostgreSQL schema changes with the release migration identity."""

import os

from .storage import database


def main():
    if not os.getenv("SENTINEL_DATABASE_URL"):
        raise SystemExit("Set the migration identity's PostgreSQL SENTINEL_DATABASE_URL.")
    with database(system=True) as db:
        db.migrate()


if __name__ == "__main__":
    main()
