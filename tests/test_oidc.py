import base64
import hashlib
import json
import os
from datetime import UTC, datetime, timedelta
from unittest.mock import patch
from urllib.parse import parse_qs, urlsplit

import jwt
from cryptography.hazmat.primitives.asymmetric import rsa

from test_workflow import IncidentFixture
from sentinel.oidc import provider


class EnterpriseAuthentication(IncidentFixture):
    def test_signed_access_token_resolves_tenant_and_role(self):
        key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
        jwk = jwt.algorithms.RSAAlgorithm.to_jwk(key.public_key(), as_dict=True)
        jwk.update(kid="test-signing-key", alg="RS256", use="sig")
        config = {
            "issuer": "https://identity.example.com",
            "audience": "sentinel-api",
            "jwks_url": "https://identity.example.com/jwks",
            "groups": {
                "sentinel-readers": {"tenant": "sandbox", "role": "viewer"},
                "another-team": {"tenant": "another-team", "role": "viewer"},
            },
        }
        now = datetime.now(UTC)
        claims = {
            "iss": config["issuer"], "aud": config["audience"], "sub": "user-123",
            "iat": now, "exp": now + timedelta(minutes=1), "groups": ["sentinel-readers"],
        }

        def authorize(**overrides):
            value = jwt.encode({**claims, **overrides}, key, algorithm="RS256", headers={"kid": jwk["kid"]})
            self.client.headers["Authorization"] = "Bearer " + value

        self.addCleanup(provider.cache_clear)
        with patch.dict(os.environ, {"SENTINEL_OIDC": json.dumps(config)}), \
                patch("sentinel.oidc.request_json", return_value={"keys": [jwk]}) as fetch:
            authorize()
            self.assertEqual(self.client.get(self.incident).status_code, 200)
            self.assertEqual(self.client.post(self.incident + "/plan").status_code, 403)
            self.assertEqual(self.client.get("/api/session").json()["actor"], "oidc:user-123")
            authorize(aud="different-api")
            self.assertEqual(self.client.get(self.incident).status_code, 401)
            authorize(exp=now - timedelta(seconds=1))
            self.assertEqual(self.client.get(self.incident).status_code, 401)
            authorize(groups=["sentinel-readers", "another-team"])
            self.assertEqual(self.client.get(self.incident).status_code, 401)
            authorize(groups=["another-team"])
            self.assertEqual(self.client.get(self.incident).status_code, 404)
            fetch.assert_called_once_with(config["jwks_url"])

            origin = "https://sentinel.example.com"
            browser = {
                "origin": origin,
                "authorization_url": "https://identity.example.com/authorize",
                "token_url": "https://identity.example.com/token",
                "client_id": "sentinel-dashboard",
                "client_secret": "fixture-only-client-secret",
            }
            self.client.headers.pop("Authorization")
            self.client.base_url = origin
            signed = jwt.encode(claims, key, algorithm="RS256", headers={"kid": jwk["kid"]})
            with patch.dict(os.environ, {"SENTINEL_BROWSER_OIDC": json.dumps(browser)}), \
                    patch("sentinel.browser_oidc.exchange", return_value=signed) as exchange:
                login = self.client.get("/api/auth/login", follow_redirects=False)
                parameters = parse_qs(urlsplit(login.headers["location"]).query)
                self.assertEqual(parameters["redirect_uri"], [origin + "/api/auth/callback"])
                self.assertEqual(parameters["code_challenge_method"], ["S256"])
                state, verifier = login.cookies["__Host-sentinel-login"].split(".")
                challenge = base64.urlsafe_b64encode(hashlib.sha256(verifier.encode()).digest()).decode()
                self.assertEqual(parameters["code_challenge"], [challenge.rstrip("=")])
                rejected = self.client.get("/api/auth/callback?state=wrong&code=fixture", follow_redirects=False)
                self.assertEqual(rejected.headers["location"], "/?signin=failed")
                exchange.assert_not_called()

                login = self.client.get("/api/auth/login", follow_redirects=False)
                state, verifier = login.cookies["__Host-sentinel-login"].split(".")
                callback = self.client.get("/api/auth/callback", params={"state": state, "code": "fixture"},
                                           follow_redirects=False)
                self.assertEqual(callback.headers["location"], "/")
                self.assertIn("HttpOnly", callback.headers["set-cookie"])
                self.assertIn("Secure", callback.headers["set-cookie"])
                exchange.assert_called_once()
                self.assertEqual(exchange.call_args.args[1:], ("fixture", verifier))
                self.assertEqual(self.client.get("/api/session").json()["role"], "viewer")
                self.assertEqual(self.client.post(self.incident + "/plan").status_code, 403)
                self.assertEqual(self.client.post("/api/auth/logout", headers={"Origin": "https://elsewhere.invalid"}).status_code, 403)
                self.assertEqual(self.client.post("/api/auth/logout", headers={"Origin": origin}).status_code, 204)
                self.assertEqual(self.client.get("/api/session").status_code, 401)
