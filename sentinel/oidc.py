"""Validate enterprise bearer tokens against a configured OIDC issuer."""

import os
from functools import lru_cache
from typing import Literal
from urllib.error import URLError

import jwt
from pydantic import AnyHttpUrl, BaseModel, model_validator

from .collector import request_json


class Group(BaseModel):
    tenant: str
    role: Literal["viewer", "collector", "operator"]


class Provider(BaseModel):
    issuer: str
    audience: str
    jwks_url: AnyHttpUrl
    groups_claim: str = "groups"
    groups: dict[str, Group]

    @model_validator(mode="after")
    def https_only(self):
        issuer_url = AnyHttpUrl(self.issuer)
        for url in (issuer_url, self.jwks_url):
            if url.scheme != "https" or url.username or url.password or url.fragment:
                raise ValueError("Issuer and JWKS must use trusted HTTPS URLs")
        return self


class FixedJwksClient(jwt.PyJWKClient):
    def fetch_data(self):
        data = request_json(self.uri)
        if self.jwk_set_cache is not None:
            self.jwk_set_cache.put(data)
        return data


@lru_cache(maxsize=4)
def provider(config):
    settings = Provider.model_validate_json(config)
    return settings, FixedJwksClient(str(settings.jwks_url), lifespan=300, timeout=5)


def account_for(token):
    config = os.getenv("SENTINEL_OIDC")
    if not config or token.count(".") != 2:
        return None
    settings, client = provider(config)
    header = jwt.get_unverified_header(token)
    if header.get("alg") != "RS256" or not isinstance(header.get("kid"), str):
        raise jwt.InvalidTokenError("Unsupported token header")
    matching = [key for key in client.get_signing_keys()
                if key.key_id == header["kid"] and key.algorithm_name == "RS256"]
    if len(matching) != 1:
        raise jwt.InvalidTokenError("Unknown or ambiguous signing key")
    signing_key, = matching
    claims = jwt.decode(token, signing_key.key, algorithms=["RS256"], issuer=settings.issuer,
                        audience=settings.audience, options={"require": ["iss", "aud", "sub", "exp", "iat"]})
    groups = claims.get(settings.groups_claim)
    if not isinstance(groups, list) or not all(isinstance(group, str) for group in groups):
        return None
    memberships = {(settings.groups[group].tenant, settings.groups[group].role)
                   for group in groups if group in settings.groups}
    if len(memberships) != 1 or not claims["sub"]:
        return None
    tenant, role = next(iter(memberships))
    return {"tenant": tenant, "actor": f"oidc:{claims['sub']}", "role": role}


def verified_account(token):
    try:
        return account_for(token)
    except (jwt.PyJWTError, URLError, TimeoutError, ValueError, KeyError, TypeError):
        return None
