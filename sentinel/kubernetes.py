"""Allowlisted, compare-and-swap Kubernetes deployment image rollbacks."""

import hashlib
import os
from typing import Annotated
from urllib.parse import quote

from pydantic import AnyHttpUrl, BaseModel, StringConstraints, TypeAdapter, model_validator

from .collector import request_json

DigestImage = Annotated[str, StringConstraints(pattern=r"^[^\s]+@sha256:[0-9a-f]{64}$")]
KubeName = Annotated[str, StringConstraints(pattern=r"^[a-z0-9]([a-z0-9.-]*[a-z0-9])?$", max_length=253)]
MARKER = "sentinel.dataops/rollback-id"
REVISION = "deployment.kubernetes.io/revision"


class RollbackTarget(BaseModel):
    tenant: str
    pipeline: str
    resource: str
    cluster: AnyHttpUrl
    token_env: str
    namespace: KubeName
    deployment: KubeName
    container: KubeName
    current_image: DigestImage
    previous_image: DigestImage

    @model_validator(mode="after")
    def validate_target(self):
        if self.cluster.scheme != "https" or self.cluster.username or self.cluster.password:
            raise ValueError("Use an HTTPS Kubernetes API URL without embedded credentials")
        if self.current_image == self.previous_image:
            raise ValueError("Expected and rollback image digests must differ")
        return self

    @property
    def binding(self):
        return hashlib.sha256(self.model_dump_json().encode()).hexdigest()

    @property
    def path(self):
        ns = quote(self.namespace, safe="")
        name = quote(self.deployment, safe="")
        return f"{str(self.cluster).rstrip('/')}/apis/apps/v1/namespaces/{ns}/deployments/{name}"

    def rollout_complete(self, action_id):
        deployment = request_json(self.path, os.environ[self.token_env])
        metadata = deployment["metadata"]
        template = deployment["spec"]["template"]["spec"]
        images = {item["name"]: item["image"] for item in template["containers"]}
        if (metadata.get("annotations", {}).get(MARKER) != action_id
                or images.get(self.container) != self.previous_image):
            return "stale"
        status = deployment.get("status", {})
        if status.get("observedGeneration", -1) < metadata["generation"]:
            return "pending"
        if any(condition.get("reason") == "ProgressDeadlineExceeded"
               for condition in status.get("conditions", [])):
            return "failed"
        desired = deployment["spec"].get("replicas", 1)
        if desired and all(status.get(key) == desired for key in
                           ("replicas", "updatedReplicas", "availableReplicas")):
            return "complete"
        return "pending"

    def apply(self, revision, action_id):
        token = os.environ[self.token_env]
        deployment = request_json(self.path, token)
        metadata = deployment["metadata"]
        annotations = metadata.get("annotations") or {}
        containers = deployment["spec"]["template"]["spec"]["containers"]
        matching = [(index, item) for index, item in enumerate(containers) if item["name"] == self.container]
        if len(matching) != 1 or deployment.get("kind") != "Deployment":
            raise ValueError("Unexpected deployment template")
        index, container = matching[0]
        if annotations.get(MARKER) == action_id:
            return "applied" if container["image"] == self.previous_image else "stale"
        if annotations.get(REVISION) != str(revision) or container["image"] != self.current_image:
            return "stale"

        image_path = f"/spec/template/spec/containers/{index}/image"
        patch = [
            {"op": "test", "path": "/metadata/resourceVersion", "value": metadata["resourceVersion"]},
            {"op": "test", "path": f"/spec/template/spec/containers/{index}/name", "value": self.container},
            {"op": "test", "path": image_path, "value": self.current_image},
            {"op": "replace", "path": image_path, "value": self.previous_image},
            {"op": "add", "path": "/metadata/annotations/sentinel.dataops~1rollback-id", "value": action_id},
        ]
        result = request_json(self.path, token, patch, method="PATCH", content_type="application/json-patch+json")
        marker = result["metadata"]["annotations"].get(MARKER)
        images = {item["name"]: item["image"] for item in result["spec"]["template"]["spec"]["containers"]}
        if marker != action_id or images.get(self.container) != self.previous_image:
            raise ValueError("Kubernetes did not confirm the requested image rollback")
        return "applied"


def target_for(tenant, pipeline, resource):
    targets = TypeAdapter(list[RollbackTarget]).validate_json(os.getenv("SENTINEL_ROLLBACK_TARGETS", "[]"))
    matches = [target for target in targets
               if (target.tenant, target.pipeline, target.resource) == (tenant, pipeline, resource)]
    if len(matches) > 1:
        raise ValueError("Multiple rollback policies match the same resource")
    return matches[0] if matches else None
