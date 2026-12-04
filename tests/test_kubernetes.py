import json
from copy import deepcopy
from unittest.mock import patch
from urllib.error import URLError

from test_workflow import IncidentFixture

CURRENT = "registry.test/payments@sha256:" + "a" * 64
PREVIOUS = "registry.test/payments@sha256:" + "b" * 64
TARGET = {
    "tenant": "sandbox", "pipeline": "payments-enrichment", "resource": "k8s/payments-enrichment",
    "cluster": "https://cluster.test", "token_env": "KUBE_TOKEN", "namespace": "staging",
    "deployment": "payments", "container": "worker", "current_image": CURRENT, "previous_image": PREVIOUS,
}


class KubernetesWorkflow(IncidentFixture):
    def test_live_rollback_uses_cas_and_recovers_after_unknown_outcome(self):
        self.client.headers["Authorization"] = "Bearer operator"
        accounts = {"operator": {"tenant": "sandbox", "actor": "engineer", "role": "operator"}}
        deployment = {
            "kind": "Deployment",
            "metadata": {"generation": 2, "resourceVersion": "910", "annotations": {"deployment.kubernetes.io/revision": "31"}},
            "spec": {"template": {"spec": {"containers": [{"name": "worker", "image": CURRENT}]}}},
        }
        patched = deepcopy(deployment)
        patched["spec"]["template"]["spec"]["containers"][0]["image"] = PREVIOUS
        marker = "sentinel.dataops/rollback-id"
        calls = []

        def request(url, token, data=None, **options):
            calls.append((data, options))
            self.assertEqual(token, "staging-token")
            self.assertTrue(url.endswith("/namespaces/staging/deployments/payments"))
            if data is None:
                return deepcopy(patched if len(calls) > 2 else deployment)
            self.assertEqual(options["method"], "PATCH")
            self.assertEqual(data[0]["value"], "910")
            self.assertEqual(data[2]["value"], CURRENT)
            self.assertEqual(data[3]["value"], PREVIOUS)
            patched["metadata"]["annotations"][marker] = data[-1]["value"]
            raise URLError("timeout after application")

        with patch.dict("os.environ", {
            "SENTINEL_DEMO": "0", "SENTINEL_ACCOUNTS": json.dumps(accounts),
            "SENTINEL_ROLLBACK_TARGETS": json.dumps([TARGET]), "KUBE_TOKEN": "staging-token",
        }), patch("sentinel.kubernetes.request_json", side_effect=request):
            self.post("plan?live=true", "awaiting_approval")
            self.assertEqual(self.client.post(self.incident + "/execute").status_code, 409)
            self.assertEqual(calls, [])
            self.assertEqual(self.client.post(self.incident + "/approve").status_code, 409)
            self.post("approve", "approved")
            self.assertEqual(self.client.post(self.incident + "/execute").status_code, 409)
            self.assertEqual(self.client.post(self.incident + "/execute?cycle=2").status_code, 409)
            self.assertEqual(calls, [])
            self.assertEqual(self.client.post(self.incident + "/execute?cycle=1").status_code, 502)
            self.post("execute", "verifying")
            self.post("execute", "verifying")
            self.assertEqual(len(calls), 3)
            pending = self.client.post(self.incident + "/verify")
            self.assertEqual(pending.status_code, 409)
            self.assertIn("rollout", pending.json()["detail"])
            patched["status"] = {"observedGeneration": 2, "replicas": 1, "updatedReplicas": 1,
                                 "availableReplicas": 1}
            missing = self.client.post(self.incident + "/verify")
            self.assertEqual(missing.status_code, 409)
            self.assertIn("observations", missing.json()["detail"])
        self.client.headers["Authorization"] = "Bearer sentinel-demo-local"
        detail = self.client.get(self.incident).json()
        self.assertEqual(detail["actions"][0]["state"], "applied")
        self.assertIn("outcome unconfirmed", detail["audit"][-2]["event"])

    def test_demo_cannot_plan_live_action(self):
        with patch.dict("os.environ", {"SENTINEL_ROLLBACK_TARGETS": json.dumps([TARGET])}):
            response = self.client.post(self.incident + "/plan?live=true")
        self.assertEqual(response.status_code, 403)

    def test_live_policy_can_require_separate_approver(self):
        accounts = {actor: {"tenant": "sandbox", "actor": actor, "role": "operator"}
                    for actor in ("planner", "reviewer")}
        with patch.dict("os.environ", {
            "SENTINEL_DEMO": "0", "SENTINEL_ACCOUNTS": json.dumps(accounts),
            "SENTINEL_ROLLBACK_TARGETS": json.dumps([TARGET]),
            "SENTINEL_SEPARATE_ROLLBACK_APPROVER": "1",
        }):
            self.client.headers["Authorization"] = "Bearer planner"
            self.assertTrue(self.client.get(self.incident).json()["live_rollback_available"])
            self.post("plan?live=true", "awaiting_approval")
            self.assertEqual(self.client.post(self.incident + "/approve?cycle=1").status_code, 403)
            self.client.headers["Authorization"] = "Bearer reviewer"
            self.post("approve", "approved")
            self.assertEqual(self.client.get(self.incident).json()["actions"][0]["actor"], "reviewer")

    def test_stateful_flink_restart_requires_approval_and_stable_reconciliation(self):

        source = {key: value for key, value in TARGET.items()
                  if key not in {"current_image", "previous_image", "container"}}
        source.update(resource="flink/payments-enrichment", upgrade_mode="savepoint")
        account = {"tenant": "sandbox", "actor": "engineer", "role": "operator"}
        flink = {
            "kind": "FlinkDeployment",
            "metadata": {"uid": "flink-uid", "generation": 7, "resourceVersion": "73"},
            "spec": {"job": {"state": "running", "upgradeMode": "savepoint"}, "restartNonce": 12},
            "status": {"jobStatus": {"state": "RUNNING"},
                       "reconciliationStatus": {"state": "DEPLOYED", "lastStableSpec": '{"spec":{"restartNonce":12}}'}},
        }
        patches = []

        def request(url, token, data=None, **options):
            self.assertIn("/apis/flink.apache.org/v1beta1/", url)
            if data:
                patches.append(data)
                self.assertEqual(data[0]["value"], "73")
                self.assertEqual(data[1]["value"], "savepoint")
                flink["spec"]["restartNonce"] = data[2]["value"]
                flink["metadata"]["generation"] += 1
                flink["metadata"]["annotations"] = {"sentinel.dataops/restart-id": data[-1]["value"]}
            return deepcopy(flink)

        with patch.dict("os.environ", {
            "SENTINEL_DEMO": "0", "SENTINEL_ACCOUNTS": json.dumps({"operator": account}),
            "SENTINEL_FLINK_RESTART_TARGETS": json.dumps([source]), "KUBE_TOKEN": "staging-token",
        }), patch("sentinel.kubernetes.request_json", side_effect=request):
            self.client.headers["Authorization"] = "Bearer operator"
            plan = "plan?restart_resource=flink%2Fpayments-enrichment"
            self.assertIn(source["resource"], self.client.get(self.incident).json()["flink_restart_resources"])
            self.post(plan, "awaiting_approval")
            self.assertEqual(self.client.post(self.incident + "/execute").status_code, 409)
            self.assertEqual(patches, [])
            self.post("approve", "approved")
            self.post("execute", "verifying")
            self.post("execute", "verifying")
            self.assertEqual(len(patches), 1)
            self.assertEqual(flink["spec"]["restartNonce"], 13)
            for index in range(2):
                self.signal("flink", "checkpoint_failures", source["resource"], 0, 0, f"checkpoint-{index}")
                self.signal("flink", "backpressure", source["resource"], 0, 0.65, f"pressure-{index}")
                self.signal("kafka", "consumer_lag", "kafka/payments.raw", 0, 10000, f"lag-{index}")
            self.assertEqual(self.client.post(self.incident + "/verify").status_code, 409)
            flink["status"]["reconciliationStatus"]["lastStableSpec"] = '{"spec":{"restartNonce":13}}'
            self.post("verify", "resolved")
