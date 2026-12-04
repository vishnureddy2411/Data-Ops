"""Exercise browser OIDC over TLS against a disposable Keycloak realm."""

import base64
import hashlib
import json
import os
import secrets
import ssl
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from shutil import which
from urllib.error import URLError
from urllib.request import urlopen

from playwright.sync_api import expect, sync_playwright

KEYCLOAK = "quay.io/keycloak/keycloak:26.8.2@sha256:7e66a96e4739239070aeaf72e4c5decf0f7f682cfc725b9f7ea2b336eaba38b3"
ISSUER = "https://127.0.0.2:18443/realms/sentinel"
ORIGIN = "https://127.0.0.1:18444"
CLIENT = "sentinel-dashboard"
ROLES = ("viewer", "operator", "unmapped")


def realm(secret, passwords):
    return {
        "realm": "sentinel",
        "enabled": True,
        "sslRequired": "all",
        "groups": [{"name": name} for name in ROLES[:2]],
        "users": [
            {
                "username": name, "enabled": True, "firstName": "Staging", "lastName": name,
                "email": f"{name}@example.invalid", "emailVerified": True,
                "groups": [f"/{name}"] if name != "unmapped" else [],
                "credentials": [{"type": "password", "value": passwords[name], "temporary": False}],
            } for name in ROLES
        ],
        "clients": [{
            "clientId": CLIENT, "enabled": True, "protocol": "openid-connect",
            "secret": secret, "publicClient": False, "standardFlowEnabled": True,
            "directAccessGrantsEnabled": False,
            "redirectUris": [ORIGIN + "/api/auth/callback"],
            "attributes": {"pkce.code.challenge.method": "S256"},
            "protocolMappers": [
                {
                    "name": "sentinel group mapping", "protocol": "openid-connect",
                    "protocolMapper": "oidc-group-membership-mapper",
                    "config": {"full.path": "false", "claim.name": "groups", "access.token.claim": "true"},
                },
                {
                    "name": "sentinel audience", "protocol": "openid-connect",
                    "protocolMapper": "oidc-audience-mapper",
                    "config": {"included.custom.audience": "sentinel-api", "access.token.claim": "true"},
                },
            ],
        }],
    }


def wait_until_ready(url, tls, timeout):
    deadline = time.monotonic() + timeout
    while True:
        try:
            with urlopen(url, timeout=3, context=tls) as response:
                return json.load(response)
        except (URLError, TimeoutError, ConnectionError) as error:
            if time.monotonic() >= deadline:
                raise RuntimeError(f"Timed out waiting for {url}") from error
            time.sleep(1)


def browser_check(cert, passwords):
    public_key = subprocess.check_output(["openssl", "x509", "-in", str(cert), "-pubkey", "-noout"])
    spki = subprocess.check_output(["openssl", "pkey", "-pubin", "-outform", "DER"], input=public_key)
    fingerprint = base64.b64encode(hashlib.sha256(spki).digest()).decode()
    chrome = which("google-chrome") or which("chromium")
    if not chrome:
        raise RuntimeError("Chrome or Chromium is required")

    with sync_playwright() as playwright:
        browser = playwright.chromium.launch(
            executable_path=chrome, args=[f"--ignore-certificate-errors-spki-list={fingerprint}"],
        )
        for role in ROLES:
            page = browser.new_page()
            page.goto(ORIGIN)
            page.get_by_role("link", name="Sign in with your identity provider").click()
            page.locator('[name="username"]').fill(role)
            page.locator('[name="password"]').fill(passwords[role])
            page.locator("#kc-login").click()
            session_status = "() => fetch('/api/session').then(response => response.status)"
            if role == "unmapped":
                expect(page.get_by_role("status")).to_contain_text("Sign-in failed")
                assert page.evaluate(session_status) == 401
            else:
                expect(page.locator("#tenant")).to_have_text(f"staging / {role}")
                identity = page.evaluate("() => fetch('/api/session').then(response => response.json())")
                assert identity["tenant"] == "staging" and identity["role"] == role, identity
                page.get_by_role("button", name="Sign out").click()
                expect(page.get_by_role("link", name="Sign in with your identity provider")).to_be_visible()
                assert page.evaluate(session_status) == 401
            page.context.close()
        browser.close()


def verify():
    secret = secrets.token_urlsafe(24)
    passwords = {role: secrets.token_urlsafe(18) for role in ROLES}
    name = f"sentinel-keycloak-{secrets.token_hex(5)}"
    with tempfile.TemporaryDirectory(prefix="sentinel-keycloak-") as folder:
        directory = Path(folder)
        cert = directory / "server.crt"
        key = directory / "server.key"
        fixture = directory / "sentinel-realm.json"
        subprocess.run([
            "openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1",
            "-subj", "/CN=127.0.0.1", "-addext", "subjectAltName=IP:127.0.0.1,IP:127.0.0.2",
            "-keyout", str(key), "-out", str(cert),
        ], check=True, capture_output=True)
        fixture.write_text(json.dumps(realm(secret, passwords)))
        # Mount only the three disposable files for the unprivileged container user.
        for path in (cert, key, fixture):
            path.chmod(0o644)

        api = None
        with (directory / "sentinel.log").open("w+") as app_log:
            try:
                subprocess.run([
                    "docker", "run", "--rm", "-d", "--name", name,
                    "-p", "127.0.0.2:18443:8443",
                    "-v", f"{cert}:/opt/keycloak/conf/test.crt:ro",
                    "-v", f"{key}:/opt/keycloak/conf/test.key:ro",
                    "-v", f"{fixture}:/opt/keycloak/data/import/sentinel-realm.json:ro",
                    KEYCLOAK, "start-dev", "--import-realm",
                    "--https-certificate-file=/opt/keycloak/conf/test.crt",
                    "--https-certificate-key-file=/opt/keycloak/conf/test.key",
                    "--hostname=https://127.0.0.2:18443",
                ], check=True)
                tls = ssl.create_default_context(cafile=str(cert))
                discovery = wait_until_ready(ISSUER + "/.well-known/openid-configuration", tls, 120)
                assert discovery["issuer"] == ISSUER, discovery["issuer"]
                api = subprocess.Popen([
                    sys.executable, "-m", "uvicorn", "sentinel.app:app", "--host", "127.0.0.1",
                    "--port", "18444", "--ssl-certfile", str(cert), "--ssl-keyfile", str(key), "--no-access-log",
                ], stdout=app_log, stderr=subprocess.STDOUT, env={
                    **os.environ, "SSL_CERT_FILE": str(cert), "SENTINEL_DB": str(directory / "sentinel.db"),
                    "SENTINEL_DATABASE_URL": "", "SENTINEL_DEMO": "0", "SENTINEL_ACCOUNTS": "{}",
                    "SENTINEL_OIDC": json.dumps({
                        "issuer": ISSUER, "audience": "sentinel-api", "jwks_url": discovery["jwks_uri"],
                        "groups": {role: {"role": role, "tenant": "staging"} for role in ROLES[:2]},
                    }),
                    "SENTINEL_BROWSER_OIDC": json.dumps({
                        "origin": ORIGIN, "authorization_url": discovery["authorization_endpoint"],
                        "token_url": discovery["token_endpoint"], "client_id": CLIENT, "client_secret": secret,
                    }),
                })
                wait_until_ready(ORIGIN + "/ready", tls, 20)
                browser_check(cert, passwords)
            except Exception:
                app_log.seek(0)
                sys.stderr.write(app_log.read())
                subprocess.run(["docker", "logs", "--tail", "70", name], check=False)
                raise
            finally:
                if api:
                    api.terminate()
                    api.wait(timeout=15)
                subprocess.run(["docker", "stop", "--time", "5", name], check=False)

    print("Keycloak HTTPS sign-in passed for viewer and operator. An unmapped account was rejected and Sentinel sign-out cleared both sessions.")


if __name__ == "__main__":
    verify()
