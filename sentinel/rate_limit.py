"""Shared per-actor quotas for authenticated API operations."""

import os
import time

from fastapi import HTTPException

from .storage import database


def take(account, bucket, default):
    limit = int(os.getenv(f"SENTINEL_{bucket.upper()}_PER_MINUTE", str(default)))
    if limit < 1:
        raise ValueError(f"{bucket} rate limit must be positive")
    epoch = int(time.time())
    window = epoch // 60
    tenant, actor = account["tenant"], account["actor"]
    with database(tenant) as db:
        accepted = db.execute(
            """INSERT INTO request_rate (tenant,actor,bucket,window,requests) VALUES (?,?,?,?,1)
               ON CONFLICT (tenant,actor,bucket) DO UPDATE SET window=excluded.window,
                  requests=CASE WHEN request_rate.window=excluded.window THEN request_rate.requests+1 ELSE 1 END
               WHERE request_rate.window<excluded.window
                  OR (request_rate.window=excluded.window AND request_rate.requests<?)
               RETURNING requests""",
            (tenant, actor, bucket, window, limit),
        ).fetchone()
        if not accepted:
            raise HTTPException(429, "Request rate limit exceeded", headers={"Retry-After": str(60 - epoch % 60)})
