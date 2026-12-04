"""Reserve daily AI provider calls before sending requests."""

import os
from datetime import UTC, datetime, timedelta

from fastapi import HTTPException

from .storage import database


def reserve(account):
    actor_limit = int(os.getenv("SENTINEL_AI_CALLS_PER_ACTOR_DAY", "10"))
    global_limit = int(os.getenv("SENTINEL_AI_CALLS_GLOBAL_DAY", "100"))
    if min(actor_limit, global_limit) < 0:
        raise ValueError("AI request budgets cannot be negative")

    with database(system=True) as db:
        db.lock("sentinel-ai-provider-budget")
        current = datetime.now(UTC)
        day = current.date().isoformat()
        counts = db.execute(
            """SELECT COALESCE(SUM(calls),0) AS total,
                      COALESCE(SUM(CASE WHEN tenant=? AND actor=? THEN calls ELSE 0 END),0) AS actor
               FROM ai_request_budget WHERE day=?""",
            (account["tenant"], account["actor"], day),
        ).fetchone()
        if counts["total"] >= global_limit or counts["actor"] >= actor_limit:
            reset = current.replace(hour=0, minute=0, second=0, microsecond=0) + timedelta(days=1)
            seconds = int((reset - current).total_seconds()) + 1
            raise HTTPException(429, "Daily AI request budget exhausted", headers={"Retry-After": str(seconds)})
        db.execute("DELETE FROM ai_request_budget WHERE day<?", (day,))
        db.execute(
            """INSERT INTO ai_request_budget (tenant,actor,day,calls) VALUES (?,?,?,1)
               ON CONFLICT (tenant,actor,day) DO UPDATE SET calls=ai_request_budget.calls+1""",
            (account["tenant"], account["actor"], day),
        )
