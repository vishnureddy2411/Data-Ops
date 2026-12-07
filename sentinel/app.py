import asyncio
import json
import logging
import os
import secrets
from contextlib import asynccontextmanager, suppress
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Annotated, Literal
from urllib.error import URLError
from uuid import uuid4

from fastapi import Depends, FastAPI, HTTPException, Query, Request, Response
from fastapi.responses import FileResponse, JSONResponse, PlainTextResponse
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from fastapi.staticfiles import StaticFiles
from psycopg.errors import QueryCanceled
from psycopg_pool import PoolTimeout, TooManyRequests
from pydantic import AwareDatetime, BaseModel, Field, FiniteFloat, StringConstraints, field_validator

from .ai_budget import reserve
from .browser_oidc import MAX_SESSION_TOKEN, SESSION_COOKIE, browser_config, router as browser_auth, same_origin
from .embeddings import configuration as embedding_config, embed
from .http_security import HTTPSecurity, RequestLog
from .kubernetes import target_for
from .notifications import configured_webhooks, queue as queue_notification, worker as notification_worker
from .oidc import verified_account
from .rate_limit import take
from .reasoning import analyze
from .storage import database, server_pool, statement_timeout_ms

ROOT = Path(__file__).parent
Name = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=200)]
HEALTH_SIGNALS = {"consumer_lag", "backpressure", "checkpoint_failures", "freshness_delay"}
VERIFY_SIGNALS = {"consumer_lag", "backpressure", "checkpoint_failures"}
CONTEXT_WINDOW = timedelta(minutes=5)
INLINE_HISTORY_LIMIT = 1000
LOG = logging.getLogger(__name__)


def now():
    return datetime.now(UTC).isoformat(timespec="microseconds")


@asynccontextmanager
async def lifespan(_app):
    with server_pool():
        async with runtime():
            yield


@asynccontextmanager
async def runtime():
    browser_config()
    expected_sources()
    statement_timeout_ms()
    with database(system=True) as db:
        if not db.postgres or os.getenv("SENTINEL_MIGRATE_ON_STARTUP", "1") == "1":
            db.migrate()
        if not db.postgres:
            db.lock("")
        completed = db.execute(
            """SELECT i.*, a.kind FROM incidents i JOIN actions a
               ON a.tenant=i.tenant AND a.incident=i.id AND a.cycle=i.cycle
               WHERE i.status='resolved' AND a.state='verified'
                 AND NOT EXISTS (SELECT 1 FROM incident_redactions r
                                 WHERE r.tenant=i.tenant AND r.incident=i.id)
                 AND NOT EXISTS (SELECT 1 FROM incident_memory m
                                 WHERE m.tenant=i.tenant AND m.incident=i.id) ORDER BY i.tenant,i.id"""
        ).fetchall()
        for incident in completed:
            key = (incident["tenant"], incident["id"])
            if db.postgres:
                db.lock(key[0])
            if not db.execute(
                """SELECT 1 FROM incident_redactions WHERE tenant=? AND incident=?
                   UNION ALL SELECT 1 FROM incident_memory WHERE tenant=? AND incident=?""",
                (*key, *key),
            ).fetchone():
                remember(db, incident, incident["kind"], incident["updated"])
    interval = int(os.getenv("SENTINEL_VERIFY_POLL_SECONDS", "0"))
    minimum = int(os.getenv("SENTINEL_VERIFY_MIN_SECONDS", "0"))
    deadline = int(os.getenv("SENTINEL_VERIFY_TIMEOUT_SECONDS", "0"))
    if min(interval, minimum, deadline) < 0 or (deadline and deadline <= minimum):
        raise ValueError("Verification timing settings are inconsistent")
    tasks = []
    if interval:
        tasks.append(asyncio.create_task(verification_worker(interval)))
    if configured_webhooks():
        tasks.append(asyncio.create_task(notification_worker()))
    try:
        yield
    finally:
        for task in tasks:
            task.cancel()
        for task in tasks:
            with suppress(asyncio.CancelledError):
                await task


app = FastAPI(title="DataOps Sentinel", version="0.4.0", lifespan=lifespan)
app.add_middleware(HTTPSecurity)
app.add_middleware(RequestLog)
app.include_router(browser_auth)
app.mount("/static", StaticFiles(directory=ROOT / "static"), name="static")


@app.exception_handler(QueryCanceled)
@app.exception_handler(PoolTimeout)
@app.exception_handler(TooManyRequests)
async def database_busy(_request, _error):
    return JSONResponse({"detail": "Database is temporarily busy"}, status_code=503,
                        headers={"Retry-After": "3"})


def identity(request: Request, credentials: Annotated[HTTPAuthorizationCredentials | None, Depends(HTTPBearer(auto_error=False))]):
    accounts = json.loads(os.getenv("SENTINEL_ACCOUNTS", "{}"))
    if os.getenv("SENTINEL_DEMO") == "1":
        accounts.setdefault("sentinel-demo-local", {
            "tenant": "sandbox", "actor": "demo-operator", "role": "operator",
        })
    if credentials and len(credentials.credentials) <= 16_384:
        for token, account in accounts.items():
            if secrets.compare_digest(token.encode(), credentials.credentials.encode()):
                return account
        account = verified_account(credentials.credentials)
        if account:
            return account
    if not request.headers.get("authorization") and (token := request.cookies.get(SESSION_COOKIE)):
        settings = browser_config()
        if settings and len(token) <= MAX_SESSION_TOKEN:
            if request.method not in {"GET", "HEAD", "OPTIONS"} and not same_origin(request, settings):
                raise HTTPException(403, "Same-origin request required")
            account = verified_account(token)
            if account and account["role"] in {"viewer", "operator"}:
                return account
    raise HTTPException(401, "Valid bearer token required", headers={"WWW-Authenticate": "Bearer"})


Identity = Annotated[dict, Depends(identity)]


def require(account, *roles):
    if account["role"] not in roles:
        raise HTTPException(403, "Your role cannot perform this operation")


def limit_ingestion(account: Identity):
    require(account, "operator", "collector")
    take(account, "ingest", 6000)


def limit_operator_actions(account: Identity):
    require(account, "operator")
    take(account, "action", 60)


class Signal(BaseModel):
    event_id: Name
    pipeline: Name
    source: Literal["kafka", "flink", "kubernetes", "git", "iceberg"]
    signal: Literal["consumer_lag", "backpressure", "checkpoint_failures",
                    "freshness_delay", "deployment", "pod_restarts"]
    resource: Name
    timestamp: AwareDatetime
    value: FiniteFloat
    threshold: FiniteFloat = Field(ge=0)

    @field_validator("timestamp")
    @classmethod
    def reject_future(cls, value):
        if value > datetime.now(UTC):
            raise ValueError("Observation timestamps cannot be in the future")
        return value


class LineageEntity(BaseModel):
    namespace: Name
    name: Name

    @property
    def key(self):
        return f"{self.namespace}/{self.name}"


class LineageEvent(BaseModel):
    job: LineageEntity
    inputs: list[LineageEntity] = Field(default_factory=list, max_length=100)
    outputs: list[LineageEntity] = Field(default_factory=list, max_length=100)


class ExpectedSource(BaseModel):
    pipeline: Name
    source: Literal["kafka", "flink", "kubernetes", "git", "iceberg"]
    resource: Name
    signal: Literal["consumer_lag", "backpressure", "checkpoint_failures", "freshness_delay"]
    max_age_seconds: int = Field(ge=30, le=86400)


class IncidentClosure(BaseModel):
    outcome: Literal["recovered_externally", "false_positive"]
    reason: Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=400)]


def expected_sources():
    configured = json.loads(os.getenv("SENTINEL_EXPECTED_SOURCES", "{}"))
    if not isinstance(configured, dict):
        raise ValueError("Expected sources must map tenant names to lists")
    result = {}
    for tenant, items in configured.items():
        if not tenant or not isinstance(items, list) or len(items) > 100:
            raise ValueError("Each tenant may register up to 100 expected sources")
        entries = [ExpectedSource.model_validate(item) for item in items]
        keys = {(entry.pipeline, entry.source, entry.resource, entry.signal) for entry in entries}
        if len(keys) != len(entries):
            raise ValueError("Expected sources must be unique within a tenant")
        result[tenant] = entries
    return result


def monitor_only():
    return os.getenv("SENTINEL_MONITOR_ONLY") == "1"


def audit(db, tenant, incident, actor, event):
    db.execute("INSERT INTO audit(tenant,incident,timestamp,actor,event) VALUES (?,?,?,?,?)",
               (tenant, incident, now(), actor, event))


def get_incident(db, tenant, incident):
    result = db.execute("SELECT * FROM incidents WHERE tenant=? AND id=?", (tenant, incident)).fetchone()
    if not result:
        raise HTTPException(404, "Incident not found")
    return result


def ingest(db, account, item):
    tenant = account["tenant"]
    observed = item.timestamp.astimezone(UTC).isoformat(timespec="microseconds")
    previous = db.execute("SELECT * FROM evidence WHERE tenant=? AND event_id=?",
                          (tenant, item.event_id)).fetchone()
    fields = (item.pipeline, observed, item.source, item.signal, item.resource, item.value, item.threshold)
    if previous:
        keys = ("pipeline", "timestamp", "source", "signal", "resource", "value", "threshold")
        if tuple(previous[key] for key in keys) != fields:
            raise HTTPException(409, "This event ID already identifies a different observation")
        return previous["incident"]
    active = db.execute(
        "SELECT * FROM incidents WHERE tenant=? AND pipeline=? AND status <> 'resolved'",
        (tenant, item.pipeline),
    ).fetchone()
    cutoff = datetime.fromisoformat(observed) - CONTEXT_WINDOW
    incident = active["id"] if active else None
    if active and observed < (datetime.fromisoformat(active["opened"]) - CONTEXT_WINDOW).isoformat(timespec="microseconds"):
        incident = None
    resolved = db.execute(
        "SELECT MAX(updated) AS resolved_at FROM incidents WHERE tenant=? AND pipeline=? AND status='resolved'",
        (tenant, item.pipeline),
    ).fetchone()["resolved_at"]
    if (not active and (not resolved or observed > resolved)
            and item.signal in HEALTH_SIGNALS and item.value > item.threshold):
        incident = db.execute("SELECT COALESCE(MAX(id), 0) + 1 AS next_id FROM incidents WHERE tenant=?",
                              (tenant,)).fetchone()["next_id"]
        db.execute("INSERT INTO incidents VALUES (?,?,?,?,?,?,0)",
                   (tenant, incident, item.pipeline, "investigating", observed, now()))
        db.execute("""UPDATE evidence SET incident=? WHERE tenant=? AND pipeline=? AND incident IS NULL
                      AND timestamp>=? AND (signal='deployment' OR signal='pod_restarts')""",
                   (incident, tenant, item.pipeline, max(cutoff.isoformat(timespec="microseconds"), resolved or "")))
        audit(db, tenant, incident, "sentinel", "Incident detected from " + item.signal)
        queue_notification(db, tenant, incident, item.pipeline, "investigating")
    db.execute("INSERT INTO evidence VALUES (?,?,?,?,?,?,?,?,?,?)",
               (tenant, item.event_id, incident, *fields))
    return incident


def timeline(db, tenant, incident, *, limit=None):
    query = """SELECT event_id,timestamp,source,signal,resource,value,threshold FROM evidence
               WHERE tenant=? AND incident=? ORDER BY timestamp,event_id"""
    return [dict(row) for row in db.execute(
        query + " LIMIT ?" if limit is not None else query,
        (tenant, incident, limit) if limit is not None else (tenant, incident),
    )]


def detail_evidence(db, tenant, incident):
    signals = tuple(sorted(HEALTH_SIGNALS))
    placeholders = ",".join("?" for _ in signals)
    key = (tenant, incident)
    predicate = f"WHERE tenant=? AND incident=? AND signal IN ({placeholders})"
    params = (*key, *signals)
    columns = "event_id,timestamp,source,signal,resource,value,threshold"
    breaches = [dict(row) for row in db.execute(
        f"SELECT {columns} FROM evidence {predicate} AND value>threshold ORDER BY timestamp,event_id LIMIT 4",
        params,
    )]
    if breaches:
        onset = datetime.fromisoformat(breaches[0]["timestamp"])
        deployment = db.execute(
            f"""SELECT {columns} FROM evidence WHERE tenant=? AND incident=?
                AND signal='deployment' AND timestamp>=? AND timestamp<=?
                ORDER BY timestamp DESC,event_id DESC LIMIT 1""",
            (*key, (onset - CONTEXT_WINDOW).isoformat(timespec="microseconds"), breaches[0]["timestamp"]),
        ).fetchone()
        if deployment:
            breaches.insert(0, dict(deployment))
    health = db.execute(
        f"""SELECT source,signal,resource,MAX(CASE WHEN value>threshold THEN 1 ELSE 0 END) AS breached
            FROM evidence {predicate} GROUP BY source,signal,resource""",
        params,
    )
    return breaches, [
        {**dict(row), "value": row["breached"], "threshold": 0}
        for row in health
    ]


def hypotheses(records):
    degraded = [event for event in records if event["signal"] in HEALTH_SIGNALS
                and event["value"] > event["threshold"]]
    if not degraded:
        return []
    onset = datetime.fromisoformat(degraded[0]["timestamp"])
    changes = [event for event in records if event["signal"] == "deployment"
               and timedelta() <= onset - datetime.fromisoformat(event["timestamp"]) <= CONTEXT_WINDOW]
    results = []
    if changes:
        change = changes[-1]
        results.append({"title": "Recent deployment may have reduced throughput",
                        "score": 0.82, "evidence": [change["event_id"], degraded[0]["event_id"]],
                        "target": change["resource"], "expected": change["value"]})
    results.append({"title": "Pipeline processing is degraded", "score": 0.55,
                    "evidence": [event["event_id"] for event in degraded[:4]]})
    return results


def impact(db, tenant, starting_points):
    edges = db.execute("SELECT upstream,downstream FROM lineage WHERE tenant=?", (tenant,))
    graph = {}
    for edge in edges:
        graph.setdefault(edge["upstream"], set()).add(edge["downstream"])
    visited = set(starting_points)
    pending = list(visited)
    while pending:
        for downstream in graph.get(pending.pop(), set()) - visited:
            visited.add(downstream)
            pending.append(downstream)
    return sorted(visited - set(starting_points))


def remember(db, entry, action, resolved):
    evidence = timeline(db, entry["tenant"], entry["id"])
    candidates = hypotheses(evidence)
    diagnosis = candidates[0]["title"] if candidates else "Undetermined cause"
    db.execute("INSERT INTO incident_memory VALUES (?,?,?,?,?,?,?)",
               (entry["tenant"], entry["id"], entry["pipeline"], resolved,
                diagnosis, action, json.dumps(evidence)))


def related_recoveries(db, tenant, incident, records):
    current = {(row["signal"], row["source"]) for row in records
               if row["signal"] in HEALTH_SIGNALS and row["value"] > row["threshold"]}
    if not current:
        return []
    memories = db.execute(
        """SELECT incident,pipeline,diagnosis,action,resolved,evidence FROM incident_memory
           WHERE tenant=? AND incident<>? ORDER BY resolved DESC LIMIT 200""",
        (tenant, incident),
    )
    matches = []
    for memory in memories:
        past = {(row["signal"], row["source"]) for row in json.loads(memory["evidence"])
                if row["signal"] in HEALTH_SIGNALS and row["value"] > row["threshold"]}
        count = len(current & past)
        if count:
            summary = {key: memory[key] for key in ("incident", "pipeline", "diagnosis", "action", "resolved")}
            summary["similarity"] = round(count / len(current | past), 3)
            matches.append(summary)
    return sorted(matches, key=lambda item: (item["similarity"], item["resolved"]), reverse=True)[:3]


@app.get("/api/memory")
def memory(account: Identity, q: Annotated[str, Query(max_length=200)] = "",
           limit: Annotated[int, Query(ge=1, le=100)] = 20):
    query = "%" + q.lower().replace("!", "!!").replace("%", "!%").replace("_", "!_") + "%"
    with database(account["tenant"]) as db:
        matches = db.execute(
            """SELECT incident,pipeline,resolved,diagnosis,action FROM incident_memory WHERE tenant=?
               AND LOWER(pipeline || ' ' || diagnosis || ' ' || action || ' ' || evidence) LIKE ? ESCAPE '!'
               ORDER BY resolved DESC,incident DESC LIMIT ?""",
            (account["tenant"], query, limit),
        )
        return [dict(row) for row in matches]


def memory_embedding(texts, account):
    key, model = embedding_config()
    if not key or not model:
        raise HTTPException(503, "Semantic memory is disabled")
    reserve(account)
    try:
        return embed(texts, key, model)
    except (URLError, TimeoutError, ValueError, KeyError, TypeError):
        raise HTTPException(502, "Embedding provider returned no usable vectors")


@app.post("/api/memory/index")
def index_memory(account: Identity):
    require(account, "operator")
    tenant = account["tenant"]
    key, model = embedding_config()
    if not key or not model:
        raise HTTPException(503, "Semantic memory is disabled")
    with database(tenant) as db:
        records = db.execute(
            """SELECT m.incident,m.pipeline,m.diagnosis,m.action,m.evidence FROM incident_memory m
               WHERE m.tenant=? AND NOT EXISTS (
                   SELECT 1 FROM memory_vectors v WHERE v.tenant=m.tenant AND v.incident=m.incident AND v.model=?
               ) ORDER BY m.resolved DESC LIMIT 20""",
            (tenant, model),
        ).fetchall()
    if not records:
        return {"indexed": 0}
    texts = []
    for record in records:
        degraded = sorted({row["signal"] + " " + row["resource"] for row in json.loads(record["evidence"])
                           if row["signal"] in HEALTH_SIGNALS and row["value"] > row["threshold"]})
        texts.append(" ".join([record["pipeline"], record["diagnosis"], record["action"], *degraded])[:3000])
    vectors = memory_embedding(texts, account)
    with database(tenant) as db:
        db.lock(tenant)
        indexed = 0
        for row, vector in zip(records, vectors, strict=True):
            incident = row["incident"]
            indexed += db.execute(
                """INSERT INTO memory_vectors
                   SELECT ?,?,?,? WHERE EXISTS (SELECT 1 FROM incident_memory WHERE tenant=? AND incident=?)
                   ON CONFLICT DO NOTHING""",
                (tenant, incident, model, json.dumps(vector), tenant, incident),
            ).rowcount
    return {"indexed": indexed}


@app.get("/api/memory/semantic")
def semantic_memory(account: Identity, q: Annotated[str, Query(min_length=1, max_length=200)],
                    limit: Annotated[int, Query(ge=1, le=20)] = 5):
    tenant = account["tenant"]
    key, model = embedding_config()
    if not key or not model:
        raise HTTPException(503, "Semantic memory is disabled")
    with database(tenant) as db:
        records = db.execute(
            """SELECT m.incident,m.pipeline,m.diagnosis,m.action,m.resolved,v.vector FROM memory_vectors v
               JOIN incident_memory m ON v.tenant=m.tenant AND v.incident=m.incident
               WHERE v.tenant=? AND v.model=? ORDER BY m.resolved DESC LIMIT 500""",
            (tenant, model),
        ).fetchall()
    if not records:
        return []
    query, = memory_embedding([q], account)
    ranked = []
    for row in records:
        entry = dict(row)
        vector = json.loads(entry.pop("vector"))
        if len(query) == len(vector):
            entry["similarity"] = round(sum(left * right for left, right in zip(query, vector, strict=True)), 4)
            ranked.append(entry)
    return sorted(ranked, key=lambda entry: entry["similarity"], reverse=True)[:limit]


@app.get("/")
def home():
    return FileResponse(ROOT / "static" / "index.html")


@app.get("/health")
def health():
    return {"status": "ok"}


@app.get("/ready")
def readiness():
    with database() as db:
        db.execute("SELECT 1 FROM incidents LIMIT 1")
    return {"status": "ready"}


def count_incidents(db, tenant):
    rows = db.execute(
        "SELECT status,COUNT(*) AS count FROM incidents WHERE tenant=? GROUP BY status", (tenant,))
    return {row["status"]: row["count"] for row in rows}


@app.get("/api/incidents/summary")
def incident_summary(account: Identity):
    with database(account["tenant"]) as db:
        tenant = account["tenant"]
        counts = count_incidents(db, tenant)
        verified = db.execute(
            """SELECT COUNT(*) AS count FROM incidents i JOIN actions a
               ON a.tenant=i.tenant AND a.incident=i.id AND a.cycle=i.cycle
               WHERE i.tenant=? AND i.status='resolved' AND a.state='verified'""", (tenant,),
        ).fetchone()
    resolved = counts.get("resolved", 0)
    return {"open": sum(counts.values()) - resolved, "awaiting_approval": counts.get("awaiting_approval", 0),
            "resolved": verified["count"]}


@app.get("/api/telemetry/expected")
def expected_telemetry(account: Identity):
    tenant = account["tenant"]
    expected = expected_sources().get(tenant, [])
    observed_at = datetime.now(UTC)
    results = []
    if expected:
        with database(tenant) as db:
            for entry in expected:
                observation = db.execute(
                    """SELECT timestamp FROM evidence WHERE tenant=? AND pipeline=? AND source=?
                       AND resource=? AND signal=? ORDER BY timestamp DESC LIMIT 1""",
                    (tenant, entry.pipeline, entry.source, entry.resource, entry.signal),
                ).fetchone()
                stamp = observation["timestamp"] if observation else None
                if stamp is None:
                    state = "missing"
                elif observed_at - datetime.fromisoformat(stamp) > timedelta(seconds=entry.max_age_seconds):
                    state = "stale"
                else:
                    state = "recent"
                results.append({**entry.model_dump(), "last_observed": stamp, "state": state})
    return results


@app.get("/api/telemetry")
def telemetry(account: Identity,
              limit: Annotated[int, Query(ge=1, le=100)] = 50,
              after_pipeline: Name | None = None, after_source: Name | None = None):
    if (after_pipeline is None) != (after_source is None):
        raise HTTPException(400, "Both telemetry cursor fields are required")
    query = """SELECT pipeline,source,MAX(timestamp) AS last_observed FROM evidence
               WHERE tenant=? AND signal IN ('consumer_lag','backpressure','checkpoint_failures','freshness_delay')"""
    parameters = [account["tenant"]]
    if after_pipeline is not None:
        query += " AND (pipeline,source) > (?,?)"
        parameters.extend((after_pipeline, after_source))
    with database(account["tenant"]) as db:
        rows = [dict(row) for row in db.execute(
            query + " GROUP BY pipeline,source ORDER BY pipeline,source LIMIT ?", (*parameters, limit + 1))]
    rows, more = rows[:limit], len(rows) > limit
    return {
        "observations": rows,
        "as_of": now(),
        "next": {key: rows[-1][key] for key in ("pipeline", "source")} if more else None,
    }


@app.get("/api/metrics", response_class=PlainTextResponse)
def metrics(account: Identity):
    tenant = account["tenant"]
    with database(tenant) as db:
        status_counts = count_incidents(db, tenant)
        actions = db.execute(
            "SELECT state,COUNT(*) AS count FROM actions WHERE tenant=? GROUP BY state", (tenant,))
        action_counts = {row["state"]: row["count"] for row in actions}
    lines = ["# TYPE sentinel_incidents gauge"]
    for status in ("investigating", "awaiting_approval", "approved", "verifying", "resolved"):
        lines.append(f'sentinel_incidents{{status="{status}"}} {status_counts.get(status, 0)}')
    lines.append("# TYPE sentinel_actions gauge")
    for state in ("pending", "approved", "rejected", "simulated", "applied", "verified", "failed", "stale"):
        lines.append(f'sentinel_actions{{state="{state}"}} {action_counts.get(state, 0)}')
    return PlainTextResponse("\n".join(lines) + "\n", media_type="text/plain; version=0.0.4")


@app.get("/api/session")
def session(account: Identity):
    return account


@app.post("/api/evidence", status_code=202, dependencies=[Depends(limit_ingestion)])
def receive_evidence(item: Signal, account: Identity):
    with database(account["tenant"]) as db:
        db.lock(account["tenant"])
        return {"incident_id": ingest(db, account, item)}


@app.post("/api/lineage", status_code=202, dependencies=[Depends(limit_ingestion)])
def receive_lineage(event: LineageEvent, account: Identity):
    pairs = [(item.key, event.job.key) for item in event.inputs]
    pairs += [(event.job.key, item.key) for item in event.outputs]
    with database(account["tenant"]) as db:
        db.executemany("INSERT INTO lineage VALUES (?,?,?) ON CONFLICT DO NOTHING",
                       [(account["tenant"], source, target) for source, target in pairs])
    return {"edges_received": len(pairs)}


@app.get("/api/incidents")
def incidents(account: Identity, response: Response, limit: Annotated[int, Query(ge=1, le=200)] = 100,
              before: Annotated[int | None, Query(ge=1, le=9223372036854775807)] = None,
              status: Literal["awaiting_approval"] | None = None):
    query = """SELECT id,pipeline,status,opened,updated,
                      (status='resolved' AND NOT EXISTS (
                          SELECT 1 FROM actions a WHERE a.tenant=incidents.tenant AND a.incident=incidents.id
                            AND a.cycle=incidents.cycle AND a.state='verified'
                      )) AS manually_closed
               FROM incidents WHERE tenant=?"""
    parameters = [account["tenant"]]
    if status is not None:
        query += " AND status=?"
        parameters.append(status)
    if before is not None:
        query += " AND id<?"
        parameters.append(before)
    with database(account["tenant"]) as db:
        rows = list(db.execute(query + " ORDER BY id DESC LIMIT ?", (*parameters, limit + 1)))
    if len(rows) > limit:
        response.headers["X-Next-Before"] = str(rows[limit - 1]["id"])
    return [{**dict(row), "manually_closed": bool(row["manually_closed"])} for row in rows[:limit]]


@app.get("/api/incidents/{incident}/evidence")
def incident_evidence(incident: int, account: Identity,
                      limit: Annotated[int, Query(ge=1, le=100)] = 50,
                      before_timestamp: Annotated[str | None, Query(max_length=40)] = None,
                      before_event: Name | None = None):
    if (before_timestamp is None) != (before_event is None):
        raise HTTPException(400, "Both evidence cursor fields are required")
    tenant = account["tenant"]
    query = """SELECT event_id,timestamp,source,signal,resource,value,threshold FROM evidence
               WHERE tenant=? AND incident=?"""
    parameters = [tenant, incident]
    if before_timestamp is not None:
        query += " AND (timestamp,event_id) < (?,?)"
        parameters.extend((before_timestamp, before_event))
    with database(tenant) as db:
        get_incident(db, tenant, incident)
        rows = [dict(row) for row in db.execute(
            query + " ORDER BY timestamp DESC,event_id DESC LIMIT ?", (*parameters, limit + 1))]
    cursor = None
    if len(rows) > limit:
        last = rows[limit - 1]
        cursor = {"before_timestamp": last["timestamp"], "before_event": last["event_id"]}
    return {"items": rows[:limit], "next": cursor}


@app.get("/api/incidents/{incident}/audit")
def incident_audit(incident: int, account: Identity,
                   limit: Annotated[int, Query(ge=1, le=100)] = 50,
                   before: Annotated[int | None, Query(ge=1, le=9223372036854775807)] = None):
    tenant = account["tenant"]
    query = "SELECT sequence,timestamp,actor,event FROM audit WHERE tenant=? AND incident=?"
    parameters = [tenant, incident]
    if before is not None:
        query += " AND sequence<?"
        parameters.append(before)
    with database(tenant) as db:
        get_incident(db, tenant, incident)
        rows = [dict(row) for row in db.execute(
            query + " ORDER BY sequence DESC LIMIT ?", (*parameters, limit + 1))]
    cursor = {"before": rows[limit - 1]["sequence"]} if len(rows) > limit else None
    return {"items": rows[:limit], "next": cursor}


@app.get("/api/incidents/{incident}")
def detail(incident: int, account: Identity, include_history: bool = True):
    tenant = account["tenant"]
    with database(tenant) as db:
        entry = dict(get_incident(db, tenant, incident))
        if include_history:
            records = timeline(db, tenant, incident, limit=INLINE_HISTORY_LIMIT + 1)
            health = records
        else:
            records, health = detail_evidence(db, tenant, incident)
        actions = [dict(row) for row in db.execute(
            """SELECT kind,state,actor,executed,expected,cycle FROM actions
               WHERE tenant=? AND incident=? ORDER BY cycle DESC LIMIT ?""",
            (tenant, incident, INLINE_HISTORY_LIMIT + 1 if include_history else 1))]
        for action in actions:
            action["expected"] = json.loads(action["expected"])
        history = [dict(row) for row in db.execute(
            "SELECT timestamp,actor,event FROM audit WHERE tenant=? AND incident=? ORDER BY sequence LIMIT ?",
            (tenant, incident, INLINE_HISTORY_LIMIT + 1))] if include_history else []
        if include_history and max(len(records), len(actions), len(history)) > INLINE_HISTORY_LIMIT:
            raise HTTPException(409, "Incident history is too large. Request include_history=false and use the paged evidence and audit endpoints.")
        analysis = db.execute(
            "SELECT generated,snapshot_size,hypotheses FROM incident_analyses WHERE tenant=? AND incident=?",
            (tenant, incident),
        ).fetchone()
        advisory = dict(analysis) if analysis else None
        if advisory:
            advisory["hypotheses"] = json.loads(advisory["hypotheses"])
            count = len(records) if include_history else db.execute(
                "SELECT COUNT(*) AS count FROM evidence WHERE tenant=? AND incident=?",
                (tenant, incident),
            ).fetchone()["count"]
            advisory["stale"] = advisory["snapshot_size"] != count
        candidates = hypotheses(records)
        live_available = False
        restart_resources = []
        if (account["role"] == "operator" and entry["status"] == "investigating"
                and os.getenv("SENTINEL_DEMO") != "1" and not monitor_only()):
            try:
                if candidates and candidates[0].get("target"):
                    live_available = target_for(tenant, entry["pipeline"], candidates[0]["target"]) is not None
                breached_flink = {row["resource"] for row in health if row["source"] == "flink"
                                  and row["signal"] in {"backpressure", "checkpoint_failures"}
                                  and row["value"] > row["threshold"]}
                restart_resources = [resource for resource in sorted(breached_flink)
                                     if target_for(tenant, entry["pipeline"], resource, restart=True)]
            except ValueError:
                LOG.warning("Kubernetes remediation policy configuration is invalid")
        manually_closed = entry["status"] == "resolved" and not (
            actions and actions[0]["state"] == "verified"
        )
        return {**entry, "manually_closed": manually_closed, "evidence": records if include_history else [],
                "hypotheses": candidates, "advisory": advisory,
                "live_rollback_available": live_available, "flink_restart_resources": restart_resources,
                "impact": impact(db, tenant, [event["resource"] for event in health
                                             if event["signal"] in HEALTH_SIGNALS]),
                "actions": actions, "audit": history,
                "related_recoveries": related_recoveries(db, tenant, incident, health)}


@app.post("/api/incidents/{incident}/analyze")
def generate_analysis(incident: int, account: Identity):
    require(account, "operator")
    api_key = os.getenv("SENTINEL_REASONING_KEY")
    model = os.getenv("SENTINEL_REASONING_MODEL")
    if not api_key or not model:
        raise HTTPException(503, "Advisory reasoning is disabled")
    tenant = account["tenant"]
    with database(tenant) as db:
        get_incident(db, tenant, incident)
        if db.execute("SELECT 1 FROM incident_redactions WHERE tenant=? AND incident=?",
                      (tenant, incident)).fetchone():
            raise HTTPException(409, "Incident payload was redacted")
        evidence = timeline(db, tenant, incident)
    reserve(account)
    try:
        result = analyze(evidence, api_key, model)
    except (URLError, TimeoutError, ValueError, KeyError, TypeError, IndexError):
        raise HTTPException(502, "Reasoning provider returned no valid evidence-linked diagnosis")
    generated = now()
    with database(tenant) as db:
        db.lock(tenant)
        if db.execute("SELECT 1 FROM incident_redactions WHERE tenant=? AND incident=?",
                      (tenant, incident)).fetchone():
            raise HTTPException(409, "Incident payload was redacted")
        if timeline(db, tenant, incident) != evidence:
            raise HTTPException(409, "Evidence changed during analysis. Retry against the latest timeline.")
        db.execute(
            """INSERT INTO incident_analyses VALUES (?,?,?,?,?)
               ON CONFLICT(tenant,incident) DO UPDATE SET generated=excluded.generated,
               snapshot_size=excluded.snapshot_size,hypotheses=excluded.hypotheses""",
            (tenant, incident, generated, len(evidence), json.dumps(result.model_dump()["hypotheses"])),
        )
        audit(db, tenant, incident, account["actor"], "Generated advisory diagnosis")
    return {"generated": generated, **result.model_dump()}


def transition(db, account, entry, status, message):
    db.execute("UPDATE incidents SET status=?,updated=? WHERE tenant=? AND id=?",
               (status, now(), entry["tenant"], entry["id"]))
    audit(db, entry["tenant"], entry["id"], account["actor"], message)
    queue_notification(db, entry["tenant"], entry["id"], entry["pipeline"], status)
    return {"status": status}


def restart_plan(entry, resource, records):
    if (os.getenv("SENTINEL_DEMO") == "1" or not any(
        row["source"] == "flink" and row["resource"] == resource
        and row["signal"] in {"backpressure", "checkpoint_failures"} and row["value"] > row["threshold"]
        for row in records
    )):
        raise HTTPException(403, "A matching Flink breach and an enabled restart policy are required")
    try:
        target = target_for(entry["tenant"], entry["pipeline"], resource, restart=True)
        if not target:
            raise HTTPException(403, "This resource has no enabled Flink restart policy")
        uid, generation, nonce = target.plan_restart()
    except (URLError, TimeoutError, ValueError, KeyError, TypeError):
        raise HTTPException(409, "Flink deployment is unavailable or cannot be restarted with the configured state policy")
    return {"resource": resource, "binding": target.binding, "operation_id": uuid4().hex,
            "namespace": target.namespace, "deployment": target.deployment, "upgrade_mode": target.upgrade_mode,
            "uid": uid, "generation": generation, "nonce": nonce}


def rollback_plan(entry, records, live):
    candidates = hypotheses(records)
    if not candidates or "target" not in candidates[0]:
        raise HTTPException(409, "A deployment observed before the symptoms is required")
    candidate = candidates[0]
    revision = candidate["expected"]
    expected = {"resource": candidate["target"], "revision": revision}
    if revision <= 0 or revision != int(revision):
        raise HTTPException(409, "A positive integer deployment revision is required")
    if not live:
        return expected
    try:
        target = target_for(entry["tenant"], entry["pipeline"], candidate["target"])
    except ValueError:
        raise HTTPException(503, "Rollback policy configuration is invalid")
    if not target or os.getenv("SENTINEL_DEMO") == "1":
        raise HTTPException(403, "This resource has no enabled Kubernetes rollback policy")
    return {**expected, "binding": target.binding, "operation_id": uuid4().hex, "deployment": target.deployment,
            "namespace": target.namespace, "container": target.container,
            "current_image": target.current_image, "previous_image": target.previous_image}


@app.post("/api/incidents/{incident}/plan", dependencies=[Depends(limit_operator_actions)])
def plan(incident: int, account: Identity, live: bool = False, restart_resource: Name | None = None):
    require(account, "operator")
    if monitor_only():
        raise HTTPException(403, "Remediation planning is disabled in monitor-only mode")
    if restart_resource and live:
        raise HTTPException(400, "Choose either a Kubernetes image rollback or a Flink restart")
    kind = ("flink_stateful_restart" if restart_resource else
            "kubernetes_image_rollback" if live else "simulate_rollback")
    tenant = account["tenant"]
    with database(tenant) as db:
        db.lock(tenant)
        entry = get_incident(db, tenant, incident)
        if entry["status"] == "awaiting_approval":
            pending = db.execute("SELECT kind,expected FROM actions WHERE tenant=? AND incident=? AND cycle=?",
                                 (tenant, incident, entry["cycle"])).fetchone()
            if pending["kind"] != kind or (restart_resource and json.loads(pending["expected"])["resource"] != restart_resource):
                raise HTTPException(409, "A different remediation plan is already awaiting approval")
            return {"status": entry["status"]}
        if entry["status"] != "investigating":
            raise HTTPException(409, "Only an investigating incident can be planned")
        records = timeline(db, tenant, incident)
        expected = restart_plan(entry, restart_resource, records) if restart_resource else rollback_plan(entry, records, live)
        cycle = entry["cycle"] + 1
        db.execute("UPDATE incidents SET cycle=? WHERE tenant=? AND id=?", (cycle, tenant, incident))
        db.execute("INSERT INTO actions VALUES (?,?,?,?,?,NULL,NULL,?)",
                   (tenant, incident, cycle, kind, "pending", json.dumps(expected)))
        db.execute("INSERT INTO action_requests VALUES (?,?,?,?)", (tenant, incident, cycle, account["actor"]))
        return transition(db, account, entry, "awaiting_approval", f"Proposed {kind}")


@app.post("/api/incidents/{incident}/close", dependencies=[Depends(limit_operator_actions)])
def close_incident(incident: int, closure: IncidentClosure, account: Identity):
    tenant = account["tenant"]
    with database(tenant) as db:
        db.lock(tenant)
        entry = get_incident(db, tenant, incident)
        if entry["status"] != "investigating":
            raise HTTPException(409, "Only an investigating incident can be closed by an operator")
        db.execute("UPDATE incidents SET status='resolved',updated=? WHERE tenant=? AND id=?",
                   (now(), tenant, incident))
        audit(db, tenant, incident, account["actor"],
              f"Operator closed incident ({closure.outcome.replace('_', ' ')}): {closure.reason}")
        return {"status": "resolved", "manually_closed": True}


@app.post("/api/incidents/{incident}/{operation}", dependencies=[Depends(limit_operator_actions)])
def operate(incident: int, operation: Literal["approve", "reject", "execute", "verify"], account: Identity,
            cycle: Annotated[int | None, Query(ge=1)] = None):
    require(account, "operator")
    if monitor_only() and operation in {"approve", "execute"}:
        raise HTTPException(403, "Remediation approval and execution are disabled in monitor-only mode")
    tenant = account["tenant"]
    with database(tenant) as db:
        db.lock(tenant)
        entry = get_incident(db, tenant, incident)
        key = (tenant, incident, entry["cycle"])
        action = db.execute("SELECT * FROM actions WHERE tenant=? AND incident=? AND cycle=?", key).fetchone()
        states = {"approve": ("awaiting_approval", "approved", "approved"),
                  "reject": ("awaiting_approval", "investigating", "rejected"),
                  "execute": ("approved", "verifying", "simulated"),
                  "verify": ("verifying", "resolved", "verified")}
        required, next_status, action_state = states[operation]
        live = action and action["kind"] in {"kubernetes_image_rollback", "flink_stateful_restart"}
        restart = live and action["kind"] == "flink_stateful_restart"
        if operation in {"approve", "reject", "execute"}:
            if (live and cycle is None) or (cycle is not None and cycle != entry["cycle"]):
                raise HTTPException(409, "Refresh the incident and confirm the current action cycle")
        name = "Flink restart" if restart else "Kubernetes image rollback"
        if live and operation == "execute":
            action_state = "applied"
        if action and action["state"] == action_state:
            return {"status": entry["status"]}
        if not action or entry["status"] != required:
            raise HTTPException(409, f"Operation requires incident state {required}")
        message = {"approve": "Operator approved rollback simulation", "reject": "Operator rejected rollback simulation",
                   "execute": "Rollback simulated", "verify": "Post-action telemetry verified recovery"}[operation]
        if live and operation == "approve" and os.getenv("SENTINEL_SEPARATE_ROLLBACK_APPROVER") == "1":
            request = db.execute("SELECT actor FROM action_requests WHERE tenant=? AND incident=? AND cycle=?",
                                 key).fetchone()
            if not request or request["actor"] == account["actor"]:
                raise HTTPException(403, "A different operator must approve this live action")
        if live and operation in {"approve", "reject"}:
            message = f"Operator {action_state} {name}"
        if operation == "execute":
            expected = json.loads(action["expected"])
            latest = db.execute(
                """SELECT value FROM evidence WHERE tenant=? AND signal='deployment' AND pipeline=? AND resource=?
                   ORDER BY timestamp DESC,event_id DESC LIMIT 1""",
                (tenant, entry["pipeline"], expected["resource"])).fetchone()
            if live:
                if os.getenv("SENTINEL_DEMO") == "1":
                    raise HTTPException(403, "Live remediation is disabled in demo mode")
                try:
                    target = target_for(tenant, entry["pipeline"], expected["resource"], restart=restart)
                    outcome = "stale"
                    if target and target.binding == expected["binding"]:
                        outcome = (target.apply(expected) if restart
                                   else target.apply(int(expected["revision"]), expected["operation_id"]))
                except (URLError, TimeoutError, ValueError, KeyError, TypeError):
                    audit(db, tenant, incident, account["actor"],
                          f"{name} outcome unconfirmed; repeat execution to reconcile")
                    return JSONResponse(status_code=502, content={
                        "detail": f"{name} outcome unconfirmed. Repeat execution to reconcile.",
                    })
                if outcome == "stale":
                    next_status, action_state, message = "investigating", "stale", f"{name} target or policy changed"
                else:
                    message = f"Kubernetes accepted the {name}"
            elif not latest or latest["value"] != expected["revision"]:
                next_status, action_state, message = "investigating", "stale", "Deployment revision changed before simulation"
            if next_status == "verifying":
                db.execute("UPDATE actions SET executed=? WHERE tenant=? AND incident=? AND cycle=?", (now(), *key))
        if operation == "verify":
            deadline = int(os.getenv("SENTINEL_VERIFY_TIMEOUT_SECONDS", "0"))
            expired = deadline and datetime.now(UTC) - datetime.fromisoformat(action["executed"]) > timedelta(seconds=deadline)
            if expired:
                next_status, action_state, message = "investigating", "failed", "Recovery verification timed out"
            elif live:
                expected = json.loads(action["expected"])
                try:
                    target = target_for(tenant, entry["pipeline"], expected["resource"], restart=restart)
                    rollout = "stale"
                    if target and target.binding == expected["binding"]:
                        rollout = target.rollout_complete(expected if restart else expected["operation_id"])
                except (URLError, TimeoutError, ValueError, KeyError, TypeError):
                    raise HTTPException(502, f"{name} status unavailable")
                if rollout == "pending":
                    raise HTTPException(409, f"Waiting for the {name} rollout to complete")
                if rollout in {"stale", "failed"}:
                    next_status, action_state, message = "investigating", rollout, f"{name} rollout {rollout}"
                else:
                    next_status, action_state, message = verify(db, tenant, incident, action["executed"])
            else:
                next_status, action_state, message = verify(db, tenant, incident, action["executed"])
        db.execute("UPDATE actions SET state=?,actor=COALESCE(actor,?) WHERE tenant=? AND incident=? AND cycle=?",
                   (action_state, account["actor"] if operation == "approve" else None, *key))
        result = transition(db, account, entry, next_status, message)
        if next_status == "resolved":
            resolved = get_incident(db, tenant, incident)
            remember(db, resolved, action["kind"], resolved["updated"])
        return result


def verify_pending():
    with database(system=True) as db:
        pending = db.execute("SELECT tenant,id FROM incidents WHERE status='verifying' ORDER BY updated").fetchall()
    for entry in pending:
        service_identity = {"tenant": entry["tenant"], "actor": "sentinel-verifier", "role": "operator"}
        try:
            operate(entry["id"], "verify", service_identity)
        except HTTPException as error:
            if error.status_code != 409:
                LOG.warning("Scheduled verification could not read incident %s (%s)", entry["id"], error.status_code)


async def verification_worker(interval):
    while True:
        await asyncio.sleep(interval)
        try:
            await asyncio.to_thread(verify_pending)
        except Exception:
            LOG.exception("Scheduled verification failed")


def verify(db, tenant, incident, executed):
    evidence = timeline(db, tenant, incident)
    required = {(row["signal"], row["resource"]) for row in evidence
                if row["signal"] in HEALTH_SIGNALS and row["value"] > row["threshold"]}
    original_thresholds = {}
    for row in evidence:
        if row["timestamp"] <= executed and row["signal"] in HEALTH_SIGNALS:
            key = (row["signal"], row["resource"])
            original_thresholds[key] = min(original_thresholds.get(key, row["threshold"]), row["threshold"])
    required.update(key for key in original_thresholds if key[0] in VERIFY_SIGNALS)
    missing = VERIFY_SIGNALS - {signal for signal, _ in required}
    required.update((signal, None) for signal in missing)
    minimum_span = timedelta(seconds=int(os.getenv("SENTINEL_VERIFY_MIN_SECONDS", "0")))
    waiting = False
    for signal, resource in sorted(required):
        readings = {}
        for row in evidence:
            if (row["timestamp"] > executed and row["signal"] == signal
                    and (resource is None or row["resource"] == resource)):
                threshold = min(row["threshold"], original_thresholds.get(
                    (row["signal"], row["resource"]), row["threshold"],
                ))
                breached = row["value"] > threshold
                readings[row["timestamp"]] = readings.get(row["timestamp"], False) or breached
        if any(list(readings.values())[-2:]):
            return "investigating", "failed", f"Recovery check failed for {signal}"
        latest = list(readings.items())[-2:]
        if len(latest) < 2:
            waiting = True
            continue
        last_breach = max((stamp for stamp, breached in readings.items() if breached), default=executed)
        healthy_since = min(stamp for stamp in readings if stamp > last_breach)
        healthy_span = datetime.fromisoformat(latest[-1][0]) - datetime.fromisoformat(healthy_since)
        waiting |= healthy_span < minimum_span
    if waiting:
        raise HTTPException(409, "Waiting for post-action observations across the recovery verification window")
    return "resolved", "verified", "Post-action telemetry verified recovery"


@app.post("/api/demo/{scenario}")
def demo(scenario: Literal["incident", "recovery"], account: Identity):
    if os.getenv("SENTINEL_DEMO") != "1" or account["actor"] != "demo-operator":
        raise HTTPException(404, "Demo unavailable")
    tenant = account["tenant"]
    pipeline = "payments-enrichment"
    observed = datetime.now(UTC)
    kafka = "kafka/payments.raw"
    flink = "flink/payments-enrichment"
    with database(tenant) as db:
        db.lock(tenant)
        entry = db.execute("SELECT * FROM incidents WHERE tenant=? AND pipeline=? ORDER BY id DESC LIMIT 1",
                           (tenant, pipeline)).fetchone()
        if scenario == "recovery":
            if not entry or entry["status"] != "verifying":
                raise HTTPException(409, "Run the simulated rollback first")
            action = db.execute("SELECT executed FROM actions WHERE tenant=? AND incident=? AND cycle=?",
                                (tenant, entry["id"], entry["cycle"])).fetchone()
            first = datetime.fromisoformat(action["executed"]) + timedelta(microseconds=1)
            if first >= observed:
                raise HTTPException(409, "Retry after the simulation completes")
            observations = [("kafka", "consumer_lag", kafka, 920, 10000),
                            ("flink", "backpressure", flink, 0.12, 0.65),
                            ("flink", "checkpoint_failures", flink, 0, 0)]
            for snapshot, timestamp in enumerate((first, observed)):
                for source, signal, resource, value, threshold in observations:
                    event_id = f"demo-{entry['id']}-{entry['cycle']}-{signal}-{snapshot}"
                    if not db.execute("SELECT 1 FROM evidence WHERE tenant=? AND event_id=?",
                                      (tenant, event_id)).fetchone():
                        ingest(db, account, Signal(event_id=event_id, pipeline=pipeline, source=source,
                                                   signal=signal, resource=resource, timestamp=timestamp,
                                                   value=value, threshold=threshold))
            return {"incident_id": entry["id"]}
        if entry and entry["status"] != "resolved":
            return {"incident_id": entry["id"]}
        sequence = entry["id"] + 1 if entry else 1
        observations = [("git", "deployment", "k8s/payments-enrichment", 31, 0),
                        ("kafka", "consumer_lag", kafka, 125000, 10000),
                        ("flink", "backpressure", flink, 0.86, 0.65),
                        ("flink", "checkpoint_failures", flink, 3, 0)]
        lead = min(timedelta(seconds=40), (observed - datetime.fromisoformat(entry["updated"])) / 2) if entry else timedelta(seconds=40)
        incident = None
        for index, (source, signal, resource, value, threshold) in enumerate(observations):
            timestamp = observed - lead if index == 0 else observed
            incident = ingest(db, account, Signal(
                event_id=f"demo-{sequence}-{signal}", pipeline=pipeline, source=source, signal=signal,
                resource=resource, timestamp=timestamp, value=value, threshold=threshold))
        db.executemany("INSERT INTO lineage VALUES (?,?,?) ON CONFLICT DO NOTHING", [
            (tenant, kafka, flink), (tenant, flink, "iceberg/payments.enriched"),
            (tenant, "iceberg/payments.enriched", "dashboard/Payments health"),
        ])
        return {"incident_id": incident}


@app.get("/api/config")
def config():
    return {"demo": os.getenv("SENTINEL_DEMO") == "1", "monitor_only": monitor_only(),
            "sso": browser_config() is not None,
            "reasoning": bool(os.getenv("SENTINEL_REASONING_KEY") and os.getenv("SENTINEL_REASONING_MODEL"))}
