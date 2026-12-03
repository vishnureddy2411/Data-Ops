"""Allowlisted, compare-and-swap Kubernetes deployment image rollbacks."""

import hashlib
import json
import os
from typing import Annotated, Literal
from urllib.parse import quote

from pydantic import AnyHttpUrl, BaseModel, StringConstraints, TypeAdapter, model_validator

from .collector import request_json

DigestImage = Annotated[str, StringConstraints(pattern=r"^[^\s]+@sha256:[0-9a-f]{64}$")]
KubeName = Annotated[str, StringConstraints(pattern=r"^[a-z0-9]([a-z0-9.-]*[a-z0-9])?$", max_length=253)]
MARKER = "sentinel.dataops/rollback-id"
RESTART_MARKER = "sentinel.dataops/restart-id"
REVISION = "deployment.kubernetes.io/revision"


class ClusterTarget(BaseModel):
    tenant: str
    pipeline: str
    resource: str
    cluster: AnyHttpUrl
    token_env: str
    namespace: KubeName
    deployment: KubeName
    @model_validator(mode="after")
    def secure_endpoint(self):
        if self.cluster.scheme != "https" or self.cluster.username or self.cluster.password or self.cluster.query or self.cluster.fragment:
            raise ValueError("Use an HTTPS Kubernetes API URL without embedded credentials")
        return self

    @property
    def binding(self):
        return hashlib.sha256(self.model_dump_json().encode()).hexdigest()

class RollbackTarget(ClusterTarget):
    container: KubeName
    current_image: DigestImage
    previous_image: DigestImage

    @model_validator(mode="after")
    def distinct_images(self):
        if self.current_image == self.previous_image:
            raise ValueError("Expected and rollback image digests must differ")
        return self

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


class FlinkRestartTarget(ClusterTarget):
    upgrade_mode: Literal["last-state", "savepoint"]

    @property
    def path(self):
        prefix = str(self.cluster).rstrip("/")
        return f"{prefix}/apis/flink.apache.org/v1beta1/namespaces/{self.namespace}/flinkdeployments/{self.deployment}"

    def read(self):
        resource = request_json(self.path, os.environ[self.token_env])
        if resource.get("kind") != "FlinkDeployment":
            raise ValueError("Unexpected Flink resource kind")
        return resource

    def plan_restart(self):
        resource = self.read()
        metadata = resource["metadata"]
        job = resource["spec"]["job"]
        status = resource.get("status", {})
        if (job.get("state") != "running" or job.get("upgradeMode") != self.upgrade_mode
                or job.get("allowNonRestoredState") is True
                or status.get("jobStatus", {}).get("state") != "RUNNING"
                or status.get("reconciliationStatus", {}).get("state") != "DEPLOYED"):
            raise ValueError("Flink deployment is not ready for the configured stateful restart")
        previous_nonce = resource["spec"].get("restartNonce") or 0
        next_nonce = previous_nonce + 1 if previous_nonce < 2 ** 53 - 1 else 1
        return metadata["uid"], metadata["generation"], next_nonce

    def apply(self, expected):
        resource = self.read()
        metadata = resource["metadata"]
        if metadata["uid"] != expected["uid"]:
            return "stale"
        annotations = metadata.get("annotations") or {}
        spec = resource["spec"]
        job = spec["job"]
        nonce = expected["nonce"]
        if annotations.get(RESTART_MARKER) == expected["operation_id"]:
            matches = (spec.get("restartNonce") == nonce and metadata["generation"] == expected["generation"] + 1)
            return "applied" if matches else "stale"
        if (metadata["generation"] != expected["generation"] or job.get("upgradeMode") != self.upgrade_mode
                or job.get("state") != "running" or job.get("allowNonRestoredState") is True
                or resource.get("status", {}).get("jobStatus", {}).get("state") != "RUNNING"):
            return "stale"
        patch = [
            {"op": "test", "path": "/metadata/resourceVersion", "value": metadata["resourceVersion"]},
            {"op": "test", "path": "/spec/job/upgradeMode", "value": self.upgrade_mode},
            {"op": "add", "path": "/spec/restartNonce", "value": nonce},
        ]
        if not annotations:
            patch.append({"op": "add", "path": "/metadata/annotations", "value": {}})
        patch.append({"op": "add", "path": "/metadata/annotations/sentinel.dataops~1restart-id",
                      "value": expected["operation_id"]})
        result = request_json(self.path, os.environ[self.token_env], patch, method="PATCH",
                              content_type="application/json-patch+json")
        if (result["spec"].get("restartNonce") != nonce
                or result["metadata"]["annotations"].get(RESTART_MARKER) != expected["operation_id"]):
            raise ValueError("Flink restart patch was not confirmed")
        return "applied"

    def rollout_complete(self, expected):
        resource = self.read()
        metadata = resource["metadata"]
        if (metadata["uid"] != expected["uid"] or metadata["generation"] != expected["generation"] + 1
                or resource["spec"].get("restartNonce") != expected["nonce"]
                or metadata.get("annotations", {}).get(RESTART_MARKER) != expected["operation_id"]):
            return "stale"
        status = resource.get("status", {})
        reconciliation = status.get("reconciliationStatus", {})
        if reconciliation.get("state") in {"ROLLING_BACK", "ROLLED_BACK"}:
            return "failed"
        stable = reconciliation.get("lastStableSpec")
        if stable and reconciliation.get("state") == "DEPLOYED" and status.get("jobStatus", {}).get("state") == "RUNNING":
            parsed = json.loads(stable)
            if parsed.get("spec", parsed).get("restartNonce") == expected["nonce"]:
                return "complete"
        return "pending"


def target_for(tenant, pipeline, resource, restart=False):
    model = FlinkRestartTarget if restart else RollbackTarget
    variable = "SENTINEL_FLINK_RESTART_TARGETS" if restart else "SENTINEL_ROLLBACK_TARGETS"
    targets = TypeAdapter(list[model]).validate_json(os.getenv(variable, "[]"))
    matches = [target for target in targets
               if (target.tenant, target.pipeline, target.resource) == (tenant, pipeline, resource)]
    if len(matches) > 1:
        raise ValueError("Multiple remediation policies match the same resource")
    return matches[0] if matches else None
