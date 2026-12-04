#!/usr/bin/env bash
# Validate access and server-side admission without creating persistent resources.
set -euo pipefail

if [[ $# != 3 ]]; then
  printf 'Usage: %s <kube-context> <staging-namespace> <kustomize-overlay>\n' "$0" >&2
  exit 2
fi
context="$1"
namespace="$2"
overlay="$3"
if [[ -z "$context" || ! "$namespace" =~ ^[a-z0-9]([a-z0-9-]*[a-z0-9])?$ || ! -d "$overlay" ]]; then
  printf 'Provide an explicit context, valid staging namespace, and overlay directory.\n' >&2
  exit 2
fi

kube=(kubectl --context="$context" --namespace="$namespace" --request-timeout=15s)
failed=0
check() {
  if "${kube[@]}" auth can-i "$@" --quiet; then
    printf 'OK %s\n' "$*"
  else
    printf 'MISSING OR UNREACHABLE %s\n' "$*" >&2
    failed=1
  fi
}

for resource in deployments.apps services poddisruptionbudgets.policy; do
  for verb in get create patch; do
    check "$verb" "$resource"
  done
done
check watch deployments.apps
check list pods
check get pods
check get pods --subresource=log
check list events
if (( failed )); then
  exit 1
fi

# Server dry-run checks the selected namespace and admission without persisting objects.
if ! "${kube[@]}" apply --dry-run=server -k "$overlay" -o name; then
  printf 'Server-side admission failed for the staging overlay.\n' >&2
  exit 1
fi

printf 'Staging permissions and manifest admission passed for %s/%s.\n' "$context" "$namespace"
printf 'Confirm dataops-sentinel-runtime is provisioned through the approved secret manager. Registry pulls and application readiness are checked after deployment.\n'
