#!/bin/sh

set -eu

namespace="${DEPLOY_NAMESPACE}"
storage_class="${DEPLOY_STORAGE_CLASS}"
# 사용자 PVC 의 StorageClass(NFS 서버 폴더). 위 값은 Redis, 로그 PVC 용이다.
user_storage_class="${DEPLOY_USER_STORAGE_CLASS:-${DEPLOY_STORAGE_CLASS}}"
# NFS 서버 데이터 PVC 의 StorageClass(d4 로컬 디스크). deploy/base/nfs-server.yaml 과 같아야 한다.
nfs_storage_class="${DEPLOY_NFS_STORAGE_CLASS:-openebs-hostpath-d4}"
overlay="${DEPLOY_OVERLAY}"
stage_label="${DEPLOY_STAGE_LABEL}"
buffer_reserve="${BUFFER_RESERVE}"
buffer_capacity="${BUFFER_CAPACITY}"
rendered="${WORKSPACE}/.kda-deploy-${BUILD_NUMBER}.yaml"
kustomization="${overlay}/kustomization.yaml"
kustomization_backup="${WORKSPACE}/.kda-deploy-kustomization-${BUILD_NUMBER}.bak"
all_resources="${WORKSPACE}/.kda-deploy-resources-${BUILD_NUMBER}.txt"
staged_resources="${WORKSPACE}/.kda-deploy-staged-resources-${BUILD_NUMBER}.txt"
applied_stages="${WORKSPACE}/.kda-deploy-applied-stages-${BUILD_NUMBER}.txt"
# The ordered rollout below must cover every one of these. The coverage
# check only asserts that each resource carries a stage label, not that
# its stage is applied, so a stage dropped from the rollout would pass.
deploy_stages="bootstrap logging redis nfs controller swlabssh"

for required_command in kubectl sed grep sort diff wc tr; do
    if ! command -v "${required_command}" >/dev/null 2>&1; then
        echo "[PreflightFailed] required command is missing: ${required_command}"
        exit 1
    fi
done

# Mirror the controller's own fail-closed rule (0 <= R <= N) so a bad build
# parameter is rejected before anything is applied to the cluster.
for policy_value in "${buffer_reserve}" "${buffer_capacity}"; do
    case "${policy_value}" in
        ''|*[!0-9]*)
            echo "[PreflightFailed] buffer policy must be non-negative integers: R=${buffer_reserve} N=${buffer_capacity}"
            exit 1
            ;;
    esac
done
if [ "${buffer_reserve}" -gt "${buffer_capacity}" ]; then
    echo "[PreflightFailed] buffer policy must satisfy R <= N: R=${buffer_reserve} N=${buffer_capacity}"
    exit 1
fi
# 이 arm 은 요청마다 파드를 만들 수도 있으므로 N=0 이면 어떤 요청도 파드를 받지
# 못한다. 오류 없이 run 하나를 통째로 버리게 되므로 여기서 막는다(cold arm 과 같다).
if [ "${buffer_capacity}" -lt 1 ]; then
    echo "[PreflightFailed] the direct warm buffer needs N>=1: N=${buffer_capacity}"
    exit 1
fi

cleanup_workspace() {
    if [ -f "${kustomization_backup}" ]; then
        mv "${kustomization_backup}" "${kustomization}"
    fi
    rm -f \
        "${rendered}" \
        "${applied_stages}" \
        "${all_resources}" \
        "${staged_resources}"
}
trap cleanup_workspace 0

require_can_i() {
    verb="$1"
    resource="$2"
    scope_args="$3"
    answer=$(kubectl auth can-i "${verb}" "${resource}" ${scope_args})
    if [ "${answer}" != "yes" ]; then
        echo "[PreflightFailed] kubectl auth can-i ${verb} ${resource} ${scope_args}: ${answer}"
        exit 1
    fi
}

verify_existing_pvc_storage_class() {
    pvc="$1"
    expected_class="${2:-${storage_class}}"
    existing_class=$(kubectl get pvc "${pvc}" -n "${namespace}" \
        --ignore-not-found \
        -o jsonpath='{.spec.storageClassName}')
    if [ -n "${existing_class}" ] && [ "${existing_class}" != "${expected_class}" ]; then
        echo "[PreflightFailed] pvc/${pvc} uses storageClass=${existing_class}, expected=${expected_class}"
        exit 1
    fi
}

apply_stage() {
    stage="$1"
    echo "[Deploy] stage=${stage}"
    kubectl apply \
        -n "${namespace}" \
        -f "${rendered}" \
        -l "${stage_label}=${stage}"
    echo "${stage}" >> "${applied_stages}"
}

echo '[Preflight] Verify cluster prerequisites'
kubectl get namespace "${namespace}" >/dev/null
kubectl get storageclass "${storage_class}" >/dev/null
kubectl get storageclass "${user_storage_class}" >/dev/null
kubectl get storageclass "${nfs_storage_class}" >/dev/null
kubectl get secret compute-ssh-key -n "${namespace}" >/dev/null
kubectl get configmap compute-public-key -n "${namespace}" >/dev/null

private_key_present=$(kubectl get secret compute-ssh-key \
    -n "${namespace}" \
    -o go-template='{{if index .data "id_rsa"}}yes{{end}}')
secret_public_key_present=$(kubectl get secret compute-ssh-key \
    -n "${namespace}" \
    -o go-template='{{if index .data "id_rsa.pub"}}yes{{end}}')
public_key_present=$(kubectl get configmap compute-public-key \
    -n "${namespace}" \
    -o go-template='{{if index .data "id_rsa.pub"}}yes{{end}}')
test "${private_key_present}" = yes
test "${secret_public_key_present}" = yes
test "${public_key_present}" = yes

require_can_i get deployments.apps "-n ${namespace}"
require_can_i create deployments.apps "-n ${namespace}"
require_can_i patch deployments.apps "-n ${namespace}"
require_can_i create daemonsets.apps "-n ${namespace}"
require_can_i patch daemonsets.apps "-n ${namespace}"
require_can_i watch deployments.apps "-n ${namespace}"
require_can_i watch daemonsets.apps "-n ${namespace}"
require_can_i get pods "-n ${namespace}"
require_can_i list pods "-n ${namespace}"
require_can_i create pods/exec "-n ${namespace}"
require_can_i get services "-n ${namespace}"
require_can_i get endpoints "-n ${namespace}"
require_can_i create clusterroles.rbac.authorization.k8s.io ""
require_can_i patch clusterroles.rbac.authorization.k8s.io ""
require_can_i create clusterrolebindings.rbac.authorization.k8s.io ""
require_can_i patch clusterrolebindings.rbac.authorization.k8s.io ""

verify_existing_pvc_storage_class controller-queue-redis-data
verify_existing_pvc_storage_class logs-pvc
verify_existing_pvc_storage_class kda-nfs-d4 "${nfs_storage_class}"

test -f "${kustomization}"
cp "${kustomization}" "${kustomization_backup}"
sed -i "s|newTag: latest|newTag: \"${IMAGE_TAG}\"|g" "${kustomization}"

if grep -Eq '^[[:space:]]*newTag:[[:space:]]*"?latest"?[[:space:]]*$' "${kustomization}"; then
    echo '[RenderFailed] overlay still contains newTag: latest'
    exit 1
fi

kubectl kustomize "${overlay}" > "${rendered}"
test -s "${rendered}"
grep -F "${CONTROLLER_IMAGE}" "${rendered}" >/dev/null
grep -F "${SWLABSSH_IMAGE}" "${rendered}" >/dev/null
grep -F "${NFS_SERVER_IMAGE}" "${rendered}" >/dev/null

# 이 arm 은 Deployment 가 없어 R/N 을 컨트롤러 env 로 받는다. 적용 전에 넣어 rollout 을
# 한 번만 한다(적용 뒤 set env 로 바꾸면 두 번 돌고, 그 사이 컨트롤러는 N 없이 뜬다).
echo "[Render] Direct warm buffer policy R=${buffer_reserve} N=${buffer_capacity}"
sh "${WORKSPACE}/deploy/scripts/set_buffer_policy.sh" "${rendered}" "${buffer_reserve}" "${buffer_capacity}"

echo '[Validate] Client render and deploy-stage coverage'
kubectl apply --dry-run=client \
    -n "${namespace}" \
    -f "${rendered}" \
    -o name \
    | sort -u > "${all_resources}"

test -s "${all_resources}"

# The workloads the ordered rollout below waits on must exist in every
# environment. Anything else may be added or removed without editing this
# script; the stage-coverage check keeps such additions honest.
for required_resource in \
    deployment.apps/controller \
    deployment.apps/controller-queue-redis \
    deployment.apps/swlabssh \
    deployment.apps/kda-nfs \
    daemonset.apps/fluent-bit \
    service/controller-service \
    service/swlabssh \
    service/kda-nfs
do
    if ! grep -Fxq "${required_resource}" "${all_resources}"; then
        echo "[ValidateFailed] required resource is missing from the render: ${required_resource}"
        cat "${all_resources}"
        exit 1
    fi
done

generated_config_count=$(grep -Ec '^configmap/fluent-bit-config-[a-z0-9]{10}$' "${all_resources}" || true)
if [ "${generated_config_count}" -ne 1 ]; then
    echo '[ValidateFailed] expected exactly one generated fluent-bit ConfigMap'
    cat "${all_resources}"
    exit 1
fi

# Every rendered resource must carry exactly one supported deploy-stage label.
# This is the invariant that matters: a newly added resource without a stage
# label would silently never be applied.
: > "${staged_resources}"
for stage in ${deploy_stages}; do
    kubectl apply --dry-run=client \
        -n "${namespace}" \
        -f "${rendered}" \
        -l "${stage_label}=${stage}" \
        -o name \
        | grep -v '^$' >> "${staged_resources}"
done
sort -o "${staged_resources}" "${staged_resources}"

staged_total=$(wc -l < "${staged_resources}" | tr -d ' ')
staged_unique=$(sort -u "${staged_resources}" | wc -l | tr -d ' ')
if [ "${staged_total}" -ne "${staged_unique}" ]; then
    echo '[ValidateFailed] a resource carries more than one deploy-stage label'
    sort "${staged_resources}" | uniq -d
    exit 1
fi

if ! diff -u "${all_resources}" "${staged_resources}"; then
    echo '[ValidateFailed] every rendered resource must have exactly one supported deploy-stage label'
    exit 1
fi

echo '[Validate] Server-side dry run'
kubectl apply --dry-run=server \
    -n "${namespace}" \
    -f "${rendered}" >/dev/null

apply_stage bootstrap

# Logging goes first so Fluent Bit is tailing before the workloads it collects
# start. Its tail input has no Read_from_Head, so anything logged before the
# DaemonSet is up is not collected.
apply_stage logging
kubectl rollout status daemonset/fluent-bit \
    -n "${namespace}" --timeout=5m

apply_stage redis
kubectl rollout status deployment/controller-queue-redis \
    -n "${namespace}" --timeout=5m

# 사용자 파드(PVC)와 연산 파드가 이 서버를 mount 하므로 그보다 먼저 띄운다. 서버가 다시 뜨면
# 붙어 있던 mount 는 hard 라 기다렸다가 이어진다(NFSv4 grace 동안 새 열기가 멈춘다).
apply_stage nfs
kubectl rollout status deployment/kda-nfs \
    -n "${namespace}" --timeout=5m

apply_stage controller
kubectl rollout status deployment/controller \
    -n "${namespace}" --timeout=5m

# 이 arm 은 compute Deployment 를 쓰지 않는다. 다른 arm(develop, reuse)이 남긴 것이
# 있으면 지운다 - 남겨 두면 그 파드가 노드 자원과 N 을 쥔다. 컨트롤러 리더도 남은
# 것을 발견하면 0 으로 내린다. 이 계정에 지울 권한이 없어도 배포는 멈추지 않는다.
kubectl delete deployment -l app=compute-pod -n "${namespace}" --ignore-not-found || echo '[Warning] could not delete the compute Deployment; the controller leader scales it to 0'

echo '[Smoke] Wait for the direct warm buffer to report its policy'
attempt=0
until kubectl exec -n "${namespace}" deployment/controller -- \
    python -c '
import json
import sys
import urllib.request

expected_r = int(sys.argv[1])
expected_n = int(sys.argv[2])

with urllib.request.urlopen(
    "http://127.0.0.1:9001/api/compute/status/",
    timeout=5,
) as response:
    status = json.load(response)

# Deployment 가 없으므로 정책 캐시·깃발도 없다. 확인할 것은 컨트롤러가 이 arm 으로
# 돌고 있고 받은 R/N 을 쓰고 있는가다.
ready = (
    status.get("allocation_mode") == "warm_buffer_direct_reuse"
    and status.get("R") == expected_r
    and status.get("N") == expected_n
)
sys.exit(0 if ready else 1)
' "${buffer_reserve}" "${buffer_capacity}" >/dev/null
do
    attempt=$((attempt + 1))
    if [ "${attempt}" -ge 40 ]; then
        echo '[SmokeFailed] direct warm buffer policy was not active within 120 seconds'
        kubectl exec -n "${namespace}" deployment/controller -- \
            python -c '
import json
import urllib.request

with urllib.request.urlopen(
    "http://127.0.0.1:9001/api/compute/status/",
    timeout=5,
) as response:
    print(json.dumps(json.load(response), sort_keys=True))
' || true
        exit 1
    fi
    sleep 3
done

apply_stage swlabssh
kubectl rollout status deployment/swlabssh \
    -n "${namespace}" --timeout=5m

# A stage whose resources were rendered but never applied leaves that
# workload on the previous build with no error until something
# downstream notices.
for stage in ${deploy_stages}; do
    if ! grep -Fxq "${stage}" "${applied_stages}"; then
        echo "[DeployFailed] stage was never applied: ${stage}"
        exit 1
    fi
done

echo '[Smoke] Verify deployed images and service readiness'
actual_controller_image=$(kubectl get deployment/controller \
    -n "${namespace}" \
    -o jsonpath='{.spec.template.spec.containers[?(@.name=="controller")].image}')
actual_swlabssh_image=$(kubectl get deployment/swlabssh \
    -n "${namespace}" \
    -o jsonpath='{.spec.template.spec.containers[?(@.name=="swlabssh")].image}')

test "${actual_controller_image}" = "${CONTROLLER_IMAGE}"
# compute 이미지는 Deployment 에 실리지 않는다. 컨트롤러가 그 이미지로 파드를 직접
# 만들므로 컨트롤러 env 가 기준이다(아래 runtime_compute_image).
test "${actual_swlabssh_image}" = "${SWLABSSH_IMAGE}"
actual_nfs_server_image=$(kubectl get deployment/kda-nfs \
    -n "${namespace}" \
    -o jsonpath='{.spec.template.spec.containers[?(@.name=="nfs-server")].image}')
test "${actual_nfs_server_image}" = "${NFS_SERVER_IMAGE}"

actual_buffer_reserve=$(kubectl exec -n "${namespace}" deployment/controller -- \
    sh -c 'printf "%s" "$BUFFER_RESERVE"')
actual_buffer_capacity=$(kubectl exec -n "${namespace}" deployment/controller -- \
    sh -c 'printf "%s" "$BUFFER_CAPACITY"')
test "${actual_buffer_reserve}" = "${buffer_reserve}"
test "${actual_buffer_capacity}" = "${buffer_capacity}"

runtime_compute_image=$(kubectl exec -n "${namespace}" \
    deployment/controller -- \
    sh -c 'printf "%s" "$COMPUTE_POD_IMAGE"')
runtime_user_image=$(kubectl exec -n "${namespace}" \
    deployment/swlabssh -- \
    sh -c 'printf "%s" "$USER_POD_IMAGE"')
runtime_user_storage_class=$(kubectl exec -n "${namespace}" \
    deployment/swlabssh -- \
    sh -c 'printf "%s" "$USER_POD_STORAGE_CLASS"')
test "${runtime_compute_image}" = "${COMPUTE_POD_IMAGE}"
test "${runtime_user_image}" = "${USER_POD_IMAGE}"
test "${runtime_user_storage_class}" = "${user_storage_class}"

ssh_node_port=$(kubectl get service/swlabssh \
    -n "${namespace}" \
    -o jsonpath='{.spec.ports[?(@.name=="ssh")].nodePort}')
test "${ssh_node_port}" = "${DEPLOY_SSH_PORT}"

redis_pod=$(kubectl get pods -n "${namespace}" \
    -l app=controller-queue-redis \
    -o jsonpath='{.items[0].metadata.name}')
kubectl exec -n "${namespace}" "${redis_pod}" -- redis-cli ping \
    | grep -Fx PONG >/dev/null

kubectl exec -n "${namespace}" deployment/controller -- \
    python -c "import urllib.request; urllib.request.urlopen('http://127.0.0.1:9001/api/health/', timeout=5).read()"

controller_endpoints=$(kubectl get endpoints controller-service \
    -n "${namespace}" \
    -o jsonpath='{.subsets[*].addresses[*].ip}')
swlabssh_endpoints=$(kubectl get endpoints swlabssh \
    -n "${namespace}" \
    -o jsonpath='{.subsets[*].addresses[*].ip}')
test -n "${controller_endpoints}"
test -n "${swlabssh_endpoints}"

fluent_bit_desired=$(kubectl get daemonset/fluent-bit \
    -n "${namespace}" \
    -o jsonpath='{.status.desiredNumberScheduled}')
fluent_bit_ready=$(kubectl get daemonset/fluent-bit \
    -n "${namespace}" \
    -o jsonpath='{.status.numberReady}')
test "${fluent_bit_desired}" -gt 0
test "${fluent_bit_ready}" -eq "${fluent_bit_desired}"

echo "[Success] image tag=${IMAGE_TAG}"
echo "[Success] direct warm buffer policy R=${buffer_reserve} N=${buffer_capacity}"
echo "[Success] SSH endpoint=${DEPLOY_SSH_HOST}:${DEPLOY_SSH_PORT}"
