import json
import os
from datetime import UTC, datetime, timedelta
from unittest.mock import patch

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
