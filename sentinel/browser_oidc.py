"""Browser sign-in using authorization code with PKCE and an HTTP-only access cookie."""

import base64
import hashlib
import json
import os
import secrets
from functools import lru_cache
from urllib.error import URLError
from urllib.parse import urlencode
from urllib.request import Request, build_opener

from fastapi import APIRouter, HTTPException, Request as WebRequest
from fastapi.responses import RedirectResponse, Response
from pydantic import AnyHttpUrl, BaseModel, SecretStr, model_validator

from .collector import NoRedirect
from .oidc import verified_account

router = APIRouter(prefix="/api/auth")
FLOW_COOKIE = "__Host-sentinel-login"
SESSION_COOKIE = "__Host-sentinel-session"
MAX_SESSION_TOKEN = 3800
COOKIE_OPTIONS = {"secure": True, "httponly": True, "samesite": "lax", "path": "/"}
SESSION_COOKIE_OPTIONS = {**COOKIE_OPTIONS, "samesite": "strict"}


class BrowserProvider(BaseModel):
    origin: AnyHttpUrl
    authorization_url: AnyHttpUrl
    token_url: AnyHttpUrl
    client_id: str
    client_secret: SecretStr
    scope: str = "openid"

    @model_validator(mode="after")
    def trusted_urls(self):
        for url in (self.origin, self.authorization_url, self.token_url):
            if url.scheme != "https" or url.username or url.password or url.query or url.fragment:
                raise ValueError("Browser OIDC URLs must use HTTPS without user info, query, or fragment")
        if self.origin.path != "/" or "openid" not in self.scope.split():
            raise ValueError("Browser OIDC requires an HTTPS origin and the openid scope")
        return self

    @property
    def redirect_uri(self):
        return str(self.origin).rstrip("/") + "/api/auth/callback"


@lru_cache(maxsize=4)
def parse_config(raw):
    return BrowserProvider.model_validate_json(raw)


def browser_config():
    raw = os.getenv("SENTINEL_BROWSER_OIDC")
    if raw:
        if not os.getenv("SENTINEL_OIDC"):
            raise RuntimeError("Browser sign-in requires SENTINEL_OIDC token validation")
        return parse_config(raw)
    return None


def same_origin(request, settings):
    return request.headers.get("origin") == str(settings.origin).rstrip("/")


def exchange(settings, code, verifier):
    data = urlencode({
        "grant_type": "authorization_code",
        "code": code,
        "redirect_uri": settings.redirect_uri,
        "client_id": settings.client_id,
        "client_secret": settings.client_secret.get_secret_value(),
        "code_verifier": verifier,
    }).encode()
    request = Request(str(settings.token_url), data=data, headers={
        "Accept": "application/json",
        "Content-Type": "application/x-www-form-urlencoded",
    })
    with build_opener(NoRedirect()).open(request, timeout=10) as upstream:
        body = upstream.read(65537)
    if len(body) > 65536:
        raise ValueError("Token response exceeds limit")
    result = json.loads(body)
    if not isinstance(result, dict) or str(result.get("token_type")).lower() != "bearer":
        raise ValueError("Expected bearer token response")
    return result.get("access_token")


@router.get("/login")
def login():
    settings = browser_config()
    if not settings:
        raise HTTPException(404, "Browser sign-in is disabled")
    state = secrets.token_urlsafe(32)
    verifier = secrets.token_urlsafe(48)
    challenge = base64.urlsafe_b64encode(hashlib.sha256(verifier.encode()).digest()).decode().rstrip("=")
    query = urlencode({
        "response_type": "code", "client_id": settings.client_id, "redirect_uri": settings.redirect_uri,
        "scope": settings.scope, "state": state, "code_challenge": challenge, "code_challenge_method": "S256",
    })
    response = RedirectResponse(f"{settings.authorization_url}?{query}", status_code=303)
    response.set_cookie(FLOW_COOKIE, f"{state}.{verifier}", max_age=300, **COOKIE_OPTIONS)
    return response


@router.get("/callback")
def callback(request: WebRequest, code: str = "", state: str = ""):
    settings = browser_config()
    if not settings:
        raise HTTPException(404, "Browser sign-in is disabled")
    expected, _, verifier = request.cookies.get(FLOW_COOKIE, "").partition(".")
    response = RedirectResponse("/?signin=failed", status_code=303)
    response.delete_cookie(FLOW_COOKIE, **COOKIE_OPTIONS)
    if not (code and len(code) <= 4096 and verifier and state.isascii() and secrets.compare_digest(expected, state)):
        return response
    try:
        token = exchange(settings, code, verifier)
    except (URLError, TimeoutError, ValueError):
        return response
    if not isinstance(token, str) or not 0 < len(token) <= MAX_SESSION_TOKEN:
        return response
    account = verified_account(token)
    if not account or account["role"] not in {"viewer", "operator"}:
        return response
    response.headers["location"] = "/"
    response.set_cookie(SESSION_COOKIE, token, max_age=3600, **SESSION_COOKIE_OPTIONS)
    return response


@router.post("/logout", status_code=204)
def logout(request: WebRequest):
    settings = browser_config()
    if not settings or not same_origin(request, settings):
        raise HTTPException(403, "Same-origin logout required")
    response = Response(status_code=204)
    response.delete_cookie(SESSION_COOKIE, **SESSION_COOKIE_OPTIONS)
    response.delete_cookie(FLOW_COOKIE, **COOKIE_OPTIONS)
    return response
