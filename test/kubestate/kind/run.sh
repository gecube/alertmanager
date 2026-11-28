#!/usr/bin/env bash
# Checks --state.kubernetes.* against a real API server in kind:
#   - RBAC limited to get and patch on a Secret (or ConfigMap) created in
#     advance;
#   - each replica owns its keys (server-side apply), others' keys survive;
#   - in-cluster discovery, token and CA;
#   - both pods force-deleted at once: silence kept, no duplicate firing;
#   - an alert that resolves while both pods are gone still gets its
#     resolved notification;
#   - the object deleted under a Role without create: Alertmanager keeps
#     working and writes again once the object is back.
#
# Usage: test/kubestate/kind/run.sh        (KEEP=1 keeps the cluster)
#        RESOURCE=configmap test/kubestate/kind/run.sh
set -euo pipefail

cd "$(dirname "$0")/../../.."
CLUSTER=${CLUSTER:-am-kubestate}
RESOURCE=${RESOURCE:-secret}
NS=am-test
P="${NS}." # key prefix: the pod namespace
K="kubectl --context kind-${CLUSTER} -n ${NS}"
step() { printf '\n== %s\n' "$*"; }
ok() { printf 'ok: %s\n' "$*"; }
fail() { printf 'FAIL: %s\n' "$*"; ${K} logs alertmanager-0 --tail=40 || true; ${K} logs alertmanager-1 --tail=40 || true; exit 1; }
cleanup() { [[ "${KEEP:-}" == 1 ]] || kind delete cluster --name "${CLUSTER}" >/dev/null 2>&1 || true; }
trap cleanup EXIT

# Retry a check for up to $1 seconds.
eventually() {
  local timeout=$1; shift
  local end=$((SECONDS + timeout))
  until "$@"; do
    ((SECONDS < end)) || return 1
    sleep 2
  done
}

notifications() { ${K} logs deploy/sink | grep -c "NOTIFY $1 KindTest" || true; }
state() { ${K} get "${RESOURCE}" alertmanager-state -o json; }
keys() { state | jq -r '(.data // {}) + (.binaryData // {}) | keys[]' | grep "^${P}" | sed "s/^${P}//" | sort | tr '\n' ' '; }
has_keys() { [[ "$(keys)" == "alertmanager-0.alerts alertmanager-0.meta alertmanager-0.nflog alertmanager-0.silences alertmanager-1.alerts alertmanager-1.meta alertmanager-1.nflog alertmanager-1.silences " ]]; }
owner() { if [[ "${RESOURCE}" == secret ]]; then state | jq -r '.data.owner | @base64d'; else state | jq -r '.data.owner'; fi; }
silences() { ${K} exec alertmanager-1 -- amtool --alertmanager.url=http://localhost:9093 silence query -q | wc -l | tr -d ' '; }
both_ready() { [[ "$(${K} get pods -l app=alertmanager -o json | jq '[.items[] | select(.status.containerStatuses[0].ready)] | length')" == 2 ]]; }
uids() { ${K} get pods -l app=alertmanager -o jsonpath='{.items[*].metadata.uid}'; }

step "cluster and image"
kind get clusters | grep -qx "${CLUSTER}" || kind create cluster --name "${CLUSTER}" --wait 120s
docker build -q -f Dockerfile.kubestate -t am-kubestate:kind . >/dev/null
kind load docker-image am-kubestate:kind --name "${CLUSTER}" >/dev/null
manifests=$(cat test/kubestate/kind/manifests.yaml)
if [[ "${RESOURCE}" == configmap ]]; then
  manifests=$(sed -e 's/^kind: Secret # state-object/kind: ConfigMap/' \
    -e '/^type: Opaque # state-object/d' \
    -e 's/^stringData: # state-object/data:/' \
    -e 's/resources: \[secrets\] # state-object/resources: [configmaps]/' \
    -e 's/--state.kubernetes.resource=secret # the default; state-object/--state.kubernetes.resource=configmap/' <<<"${manifests}")
fi
kubectl --context "kind-${CLUSTER}" apply -f - <<<"${manifests}" >/dev/null
${K} rollout status statefulset/alertmanager --timeout=180s >/dev/null
${K} rollout status deploy/sink --timeout=180s >/dev/null
${K} rollout status deploy/sender --timeout=180s >/dev/null
ok "deployed"

step "writes with get and patch only"
eventually 60 has_keys || fail "keys not written: $(keys)"
ok "keys: $(keys)"
[[ "$(owner)" == "platform team" ]] || fail "someone else's key was lost"
ok "someone else's key kept"
field=$([[ "${RESOURCE}" == secret ]] && echo f:data || echo f:binaryData)
managers=$(${K} get "${RESOURCE}" alertmanager-state --show-managed-fields -o json \
  | jq -r --arg f "${field}" '.metadata.managedFields[] | select(.operation=="Apply") | "\(.manager)=\(.fieldsV1[$f] | keys | map(ltrimstr("f:")) | sort | join(","))"' | sort | tr '\n' ' ')
for i in 0 1; do
  want="alertmanager-${P}alertmanager-${i}=${P}alertmanager-${i}.alerts,${P}alertmanager-${i}.meta,${P}alertmanager-${i}.nflog,${P}alertmanager-${i}.silences"
  [[ "${managers}" == *"${want}"* ]] || fail "unexpected field ownership: ${managers}"
done
ok "each replica owns only its keys"
if ${K} logs alertmanager-0 | grep -q 'state storage enabled'; then ok "in-cluster discovery"; else fail "feature not enabled"; fi

step "first notification"
eventually 60 bash -c "[[ \$(${K} logs deploy/sink | grep -c 'NOTIFY firing KindTest') -ge 1 ]]" || fail "no notification"
sleep 15
[[ "$(notifications firing)" == 1 ]] || fail "expected 1 firing notification, got $(notifications firing)"
ok "1 firing notification"

step "rolling restart while the alert fires"
${K} rollout restart statefulset/alertmanager >/dev/null
${K} rollout status statefulset/alertmanager --timeout=180s >/dev/null
sleep 45
[[ "$(notifications firing)" == 1 ]] || fail "duplicate firing after a rolling restart: $(notifications firing)"
ok "no duplicate firing"

${K} exec alertmanager-0 -- amtool --alertmanager.url=http://localhost:9093 silence add alertname=Muted --comment=kind --duration=1h >/dev/null
sleep 5

step "both pods force-deleted at once"
before=$(uids)
${K} delete pod alertmanager-0 alertmanager-1 --grace-period=0 --force >/dev/null 2>&1
eventually 120 bash -c "[[ \"\$(${K} get pods -l app=alertmanager -o jsonpath='{.items[*].metadata.uid}')\" != \"${before}\" ]]" || fail "pods not replaced"
eventually 120 both_ready || fail "pods not ready"
[[ "$(silences)" == 1 ]] || fail "silence lost"
ok "silence kept"
sleep 45 # restore grace (30s) and a few group intervals
[[ "$(notifications firing)" == 1 ]] || fail "duplicate firing: $(notifications firing)"
ok "no duplicate firing"

step "alert resolves while both pods are gone"
${K} scale deploy/sender --replicas=0 >/dev/null
before=$(uids)
${K} delete pod alertmanager-0 alertmanager-1 --grace-period=0 --force >/dev/null 2>&1
eventually 120 bash -c "[[ \"\$(${K} get pods -l app=alertmanager -o jsonpath='{.items[*].metadata.uid}')\" != \"${before}\" ]]" || fail "pods not replaced"
eventually 120 both_ready || fail "pods not ready"
eventually 90 bash -c "[[ \$(${K} logs deploy/sink | grep -c 'NOTIFY resolved KindTest') -ge 1 ]]" || fail "no resolved notification"
sleep 15
[[ "$(notifications resolved)" == 1 ]] || fail "expected 1 resolved, got $(notifications resolved)"
ok "resolved sent once"

step "the alert fires again during a rolling restart"
# A replica that restarts may not be reachable by the sender at first (DNS
# still has the old address). It must not answer its peer's new firing
# notification with a false resolved.
${K} rollout restart statefulset/alertmanager >/dev/null
${K} scale deploy/sender --replicas=1 >/dev/null
${K} rollout status statefulset/alertmanager --timeout=180s >/dev/null
sleep 60
[[ "$(notifications firing)" == 2 ]] || fail "expected 2 firing in total, got $(notifications firing)"
[[ "$(notifications resolved)" == 1 ]] || fail "false resolved: $(notifications resolved) in total"
ok "one new firing, no false resolved"

step "${RESOURCE} deleted, Role has no create"
${K} delete "${RESOURCE}" alertmanager-state >/dev/null
sleep 15
eventually 30 bash -c "${K} logs alertmanager-0 | grep -q 'RBAC: the service account needs get and patch'" || fail "no RBAC hint in the log"
both_ready || fail "pods not ready without the ${RESOURCE}"
ok "still ready, RBAC hint logged"
if [[ "${RESOURCE}" == secret ]]; then ${K} create secret generic alertmanager-state >/dev/null; else ${K} create configmap alertmanager-state >/dev/null; fi
eventually 60 bash -c "[[ \$(${K} get ${RESOURCE} alertmanager-state -o json | jq '(.data // {}) + (.binaryData // {}) | length') -ge 8 ]]" || fail "not written again"
eventually 30 bash -c "${K} logs alertmanager-0 | grep -q 'writing state works again'" || fail "no recovery in the log"
ok "written again after the ${RESOURCE} came back"

step "no panics"
for p in alertmanager-0 alertmanager-1; do
  if ${K} logs "$p" | grep -qi panic; then fail "panic in $p"; fi
done
ok "none"

printf '\nALL KIND CHECKS PASSED (%s)\n' "${RESOURCE}"
