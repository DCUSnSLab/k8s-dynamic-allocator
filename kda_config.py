"""Shared runtime settings for the k8s-dynamic-allocator deployment.

Note:
    This file is copied into runtime images and read by controller, compute
    agent, and swlabssh processes. Cluster-specific deployment values are
    supplied by the Kubernetes overlay or image build arguments.
"""

import os


DEFAULT_NAMESPACE = os.getenv("K8S_NAMESPACE") or "swlabpods"

REDIS_URL = "redis://controller-queue-redis:6379/0"
CONTROLLER_RELEASE_HOST = "controller-service"
CONTROLLER_RELEASE_PORT = 9001
CONTROLLER_RELEASE_PATH = "/api/compute/release/"
CONTROLLER_RELEASE_TIMEOUT_SECONDS = 10
WAIT_QUEUE_PREFIX = "kda:waitq"
DEFAULT_COMPUTE_TYPE = "general"
CONTROLLER_LEASE_NAME = "controller-leader"
LEASE_DURATION_SECONDS = 15
LEASE_RENEW_INTERVAL_SECONDS = 5
LEASE_RETRY_INTERVAL_SECONDS = 2

WAIT_QUEUE_TIMEOUT_SECONDS = 1800
WAIT_QUEUE_TICKET_TTL_SECONDS = 7200
WAIT_QUEUE_LOCK_TTL_SECONDS = 60
WAIT_QUEUE_LOCK_RENEW_SECONDS = 20
WAIT_QUEUE_ALLOCATING_TTL_SECONDS = 60
WAIT_QUEUE_CLIENT_TIMEOUT_SECONDS = 60
COMPUTE_NOT_READY_GRACE_SECONDS = 30
ASSIGNED_CONTEXT_TTL_SECONDS = 2592000
COMPUTE_AVAILABLE_TTL_SECONDS = 600
WAIT_QUEUE_MAX_RETRIES = 3
WAIT_QUEUE_WORKER_INTERVAL_SECONDS = 1.0
WAIT_QUEUE_COMPUTE_REFRESH_SECONDS = 15.0
WAIT_QUEUE_BATCH_LIMIT = 10
WAIT_QUEUE_MOUNT_CONCURRENCY = 10

COMPUTE_AVAILABILITY_WATCH_ENABLED = True
COMPUTE_AVAILABILITY_WATCH_TIMEOUT_SECONDS = 60
COMPUTE_AVAILABILITY_WATCH_RETRY_SECONDS = 1.0

BUFFER_RECONCILE_DEBOUNCE_SECONDS = 0.2
BUFFER_RECONCILE_RESYNC_SECONDS = 60
BUFFER_POLICY_READY_TTL_SECONDS = 15
BUFFER_POLICY_READY_RENEW_SECONDS = 5
BUFFER_SCALE_DOWN_GATE_TTL_SECONDS = 15
BUFFER_SCALE_DOWN_GATE_RENEW_SECONDS = 5
BUFFER_SCALE_DOWN_WAIT_TIMEOUT_SECONDS = 10

COMPUTE_AGENT_TIMEOUT_SECONDS = 30.0
COMPUTE_AGENT_MOUNT_TIMEOUT_SECONDS = 30.0
COMPUTE_AGENT_UNMOUNT_TIMEOUT_SECONDS = 30.0
COMPUTE_AGENT_HTTP_PORT = 8080
COMPUTE_AGENT_PORT = COMPUTE_AGENT_HTTP_PORT
COMPUTE_AGENT_TCP_PORT = 8081
COMPUTE_AGENT_RELEASE_NOTIFY_DEBOUNCE_SECONDS = 10
COMPUTE_AGENT_IDLE_RELEASE_SECONDS = 60

TCP_KEEPIDLE = 10
TCP_KEEPINTVL = 5
TCP_KEEPCNT = 3

LOG_FORMAT = "detailed"
APP_LOG_LEVEL = "INFO"

try:
    c
except NameError:
    c = None

if c is not None:
    # pyrefly: ignore [missing-import]
    from kubessh.authentication.dummy import DummyAuthenticator

    c.KubeSSH.host_key_path = "./kubessh/dummy-kubessh-host-key"
    c.KubeSSH.debug = False
    c.KubeSSH.authenticator_class = DummyAuthenticator
    c.KubeSSH.default_namespace = DEFAULT_NAMESPACE

    # 사용자 파드 shell 컨테이너의 자원을 환경 변수로 바꾼다(재실험에서 사용자 수마다 크기가 다름).
    # KDA_USER_POD_CPU_REQUEST, KDA_USER_POD_CPU_LIMIT, KDA_USER_POD_MEMORY_REQUEST, KDA_USER_POD_MEMORY_LIMIT 중
    # 준 것만 바꾸고, 하나도 없으면 kubessh 의 기본 틀을 그대로 쓴다. 노드 선택과 나머지 틀은 바꾸지 않는다.
    # 예: Baseline 50명은 요청 = 한도 1코어, 8550Mi(자원 상한 50코어, 418GiB 를 50명으로 나눈 값).
    _user_pod_sizes = {
        key: os.getenv("KDA_USER_POD_" + key)
        for key in ("CPU_REQUEST", "CPU_LIMIT", "MEMORY_REQUEST", "MEMORY_LIMIT")
    }
    if any(_user_pod_sizes.values()):
        import copy

        # pyrefly: ignore [missing-import]
        from kubessh.pod import UserPod

        _trait = UserPod.class_traits()["pod_template"]
        try:
            _template = _trait.default()  # traitlets 5 에서는 default_value 가 비어 있을 수 있다
        except Exception:
            _template = _trait.default_value
        _template = copy.deepcopy(_template)
        _shell = [ctn for ctn in _template["spec"]["containers"] if ctn.get("name") == "shell"]
        if len(_shell) != 1:
            raise RuntimeError("사용자 파드 틀에서 shell 컨테이너를 찾지 못함")
        _resources = _shell[0].setdefault("resources", {})
        for _kind, _field in (("CPU", "cpu"), ("MEMORY", "memory")):
            for _part, _section in (("REQUEST", "requests"), ("LIMIT", "limits")):
                _value = _user_pod_sizes[_kind + "_" + _part]
                if _value:
                    _resources.setdefault(_section, {})[_field] = _value
        c.UserPod.pod_template = _template

    # 사용자 PVC 크기를 환경 변수 KDA_USER_PVC_SIZE(예: 10Gi)로 바꾼다. kubessh 의 PVC 틀은 5Gi 로 고정이라 실험 작업 7종이 든
    # 사용자 파드 이미지의 복사본과 작업 입력, run 하나의 결과물이 들어가지 않는다. 비우면 kubessh 의 틀을 그대로 쓴다.
    _pvc_size = (os.getenv("KDA_USER_PVC_SIZE") or "").strip()
    if _pvc_size:
        import copy

        # pyrefly: ignore [missing-import]
        from kubessh.pod import UserPod

        _pvc_trait = UserPod.class_traits()["pvc_templates"]
        try:
            _pvc_templates = _pvc_trait.default()
        except Exception:
            _pvc_templates = _pvc_trait.default_value
        _pvc_templates = copy.deepcopy(list(_pvc_templates))
        if not _pvc_templates:
            raise RuntimeError("사용자 PVC 틀이 비어 있음")
        for _pvc in _pvc_templates:
            _pvc.setdefault("spec", {}).setdefault("resources", {}).setdefault("requests", {})["storage"] = _pvc_size
        c.UserPod.pvc_templates = _pvc_templates
