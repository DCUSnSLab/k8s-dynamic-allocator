"""
Compute Agent - HTTP API Server
"""

import asyncio
import logging
import os
import runpy
import sys
import time
from datetime import datetime
from pathlib import Path
from typing import Optional

from fastapi import FastAPI, Header, HTTPException
from fastapi.responses import JSONResponse
from pydantic import BaseModel

def _config_value_to_env(value):
    if isinstance(value, bool):
        return "true" if value else "false"
    return str(value)


def _extract_config_file(argv):
    config_file = None
    cleaned = [argv[0]]
    index = 1

    while index < len(argv):
        arg = argv[index]
        if arg == "--config-file":
            if index + 1 >= len(argv):
                raise SystemExit("--config-file requires a path")
            config_file = argv[index + 1]
            index += 2
            continue
        if arg.startswith("--config-file="):
            config_file = arg.split("=", 1)[1]
            index += 1
            continue

        cleaned.append(arg)
        index += 1

    argv[:] = cleaned
    return config_file


def _load_config_defaults(config_file):
    if not config_file:
        return

    config_path = Path(config_file)
    if not config_path.is_absolute():
        config_path = Path.cwd() / config_path

    values = runpy.run_path(str(config_path))
    os.environ.setdefault("KDA_CONFIG_FILE", str(config_path))

    for name, value in values.items():
        if not name.isupper() or value is None:
            continue
        if isinstance(value, (str, int, float, bool)):
            os.environ.setdefault(name, _config_value_to_env(value))

    namespace = values.get("DEFAULT_NAMESPACE")
    if namespace:
        os.environ.setdefault("K8S_NAMESPACE", str(namespace))


_load_config_defaults(_extract_config_file(sys.argv))

from session_handler import session_handler
from workspace_connector import WorkspaceConnector, workspace_mount_mode

HTTP_PORT = int(os.getenv("COMPUTE_AGENT_HTTP_PORT") or os.getenv("COMPUTE_AGENT_PORT", "8080"))
TCP_TERMINAL_PORT = int(os.getenv("COMPUTE_AGENT_TCP_PORT", "8081"))

_LOG_FORMAT = os.getenv("LOG_FORMAT", "detailed").lower()
_APP_LOG_LEVEL = os.getenv("APP_LOG_LEVEL", "INFO").upper()
_LOG_LEVEL = getattr(logging, _APP_LOG_LEVEL, logging.INFO)
_handler = logging.StreamHandler()
if _LOG_FORMAT == "json":
    from pythonjsonlogger import jsonlogger
    _handler.setFormatter(jsonlogger.JsonFormatter(
        '%(asctime)s %(levelname)s %(name)s %(message)s',
        rename_fields={'asctime': 'ts', 'levelname': 'level', 'name': 'logger'},
        datefmt='%Y-%m-%dT%H:%M:%S%z',
    ))
    logging.basicConfig(level=_LOG_LEVEL, handlers=[_handler], force=True)
else:
    _handler.setFormatter(logging.Formatter(
        fmt='[%(asctime)s] [%(levelname)s] %(message)s',
        datefmt='%Y-%m-%d %H:%M:%S %z',
    ))
    logging.basicConfig(level=_LOG_LEVEL, handlers=[_handler], force=True)
logger = logging.getLogger(__name__)

app = FastAPI(
    title="Compute Agent",
    description="Warm buffer compute pod agent for SSHFS mount and command execution",
    version="1.0.0"
)

workspace_connector = WorkspaceConnector()


class FormattedJSONResponse(JSONResponse):
    def render(self, content) -> bytes:
        import json
        return (json.dumps(content, indent=2, ensure_ascii=False) + "\n").encode("utf-8")


class MountRequest(BaseModel):
    user_pod_ip: str
    command: str
    user_pod: Optional[str] = None


class AgentStatus:
    IDLE = "idle"
    MOUNTING = "mounting"
    RUNNING = "running"
    COMPLETED = "completed"
    ERROR = "error"


class AgentState:
    READY_STATUSES = {AgentStatus.IDLE, AgentStatus.RUNNING, AgentStatus.COMPLETED}

    def __init__(self):
        self.status = AgentStatus.IDLE
        self.user_pod_ip: Optional[str] = None
        self.user_pod: Optional[str] = None
        self.command: Optional[str] = None
        self.started_at: Optional[datetime] = None
        self.error: Optional[str] = None
        self._lock = asyncio.Lock()

    async def set_mounting(self, user_pod_ip: str, user_pod: Optional[str], command: str):
        async with self._lock:
            self.status = AgentStatus.MOUNTING
            self.user_pod_ip = user_pod_ip
            self.user_pod = user_pod
            self.command = command
            self.started_at = datetime.now()

    async def set_running(self):
        async with self._lock:
            self.status = AgentStatus.RUNNING

    async def set_error(self, error: str):
        async with self._lock:
            self.status = AgentStatus.ERROR
            self.error = error

    async def reset(self):
        async with self._lock:
            self.status = AgentStatus.IDLE
            self.user_pod_ip = None
            self.user_pod = None
            self.command = None
            self.started_at = None
            self.error = None

    async def snapshot(self) -> dict:
        async with self._lock:
            return {
                "status": self.status,
                "user_pod_ip": self.user_pod_ip,
                "user_pod": self.user_pod,
                "command": self.command,
                "started_at": self.started_at.isoformat() if self.started_at else None,
                "error": self.error,
            }

    async def is_ready(self) -> bool:
        async with self._lock:
            return self.status in self.READY_STATUSES


state = AgentState()


@app.get("/")
async def root():
    return FormattedJSONResponse({
        "service": "Compute Agent",
        "status": "running"
    })


@app.get("/status")
async def get_status():
    data = await state.snapshot()
    data["sessions"] = session_handler.get_sessions()
    return FormattedJSONResponse(data)


@app.get("/ready")
async def get_ready():
    ready = await state.is_ready()
    snapshot = await state.snapshot()
    return FormattedJSONResponse(
        {
            "status": "ready" if ready else "not_ready",
            "agent_status": snapshot["status"],
            "sessions": len(session_handler.get_sessions()),
        },
        status_code=200 if ready else 503,
    )


# 컨트롤러가 요청마다 대상 파드 이름을 실어 보낸다(X-Compute-Pod). 파드 IP 는 파드가 지워지면 몇 초 만에
# 새 파드에 다시 배정된다. 지워진 파드 앞으로 보낸 요청은 연결을 못 맺은 채 매달려 있다가(운영체제가 1, 3,
# 7, 15초에 연결을 다시 시도한다) 같은 IP 를 받은 새 파드에 닿을 수 있고, 그것이 /unmount 면 새 주인의
# 세션을 끊는다(12/15, 12/16 실험 2 의 세션 강제 종료 2건). 이름이 이 파드와 다르면 받지 않는다. 이름이 없는
# 요청은 예전처럼 받는다. 이 파드의 이름은 HOSTNAME 이다(파드 이름, 대신 반납 요청도 이 값을 쓴다).
POD_NAME = os.environ.get("HOSTNAME", "")


def _reject_other_pod(operation: str, target_pod: Optional[str]) -> None:
    if target_pod and POD_NAME and target_pod != POD_NAME:
        logger.warning(
            "[Warning] operation=%s status=rejected reason=other_pod target_pod=%s pod=%s",
            operation,
            target_pod,
            POD_NAME,
        )
        # 409 는 "작업 중" 에 이미 쓰므로 뜻이 맞는 421(다른 서버로 갈 요청)을 쓴다.
        raise HTTPException(
            status_code=421,
            detail=f"Request for {target_pod} reached {POD_NAME}",
        )


@app.post("/mount")
async def mount(request: MountRequest, x_compute_pod: Optional[str] = Header(None)):
    _reject_other_pod("mount", x_compute_pod)
    if state.status not in [AgentStatus.IDLE, AgentStatus.COMPLETED, AgentStatus.ERROR]:
        raise HTTPException(
            status_code=409,
            detail=f"Agent is busy (status: {state.status})"
        )

    await state.set_mounting(request.user_pod_ip, request.user_pod, request.command)

    logger.info(
        "[MountRequested] user_pod=%s user_pod_ip=%s",
        request.user_pod or "",
        request.user_pod_ip,
    )

    workspace_connector.attach_user_pod(request.user_pod_ip)

    logger.info("[MountContextAccepted] tcp_port=%s", TCP_TERMINAL_PORT)
    await state.set_running()
    await session_handler.begin_session_lifecycle(
        user_pod_ip=request.user_pod_ip,
        user_pod=request.user_pod or "",
    )

    return FormattedJSONResponse({
        "status": "success",
        "message": "Mount context accepted, ready for TCP connection",
        "user_pod_ip": request.user_pod_ip,
        "tcp_port": TCP_TERMINAL_PORT
    })


@app.post("/unmount")
async def unmount(x_compute_pod: Optional[str] = Header(None)):
    _reject_other_pod("unmount", x_compute_pod)
    cleanup_started = time.perf_counter()

    if workspace_connector.user_pod_ip is None:
        logger.info("[Unmounted] cleanup_ms=0 status=already_unmounted")
        return FormattedJSONResponse({
            "status": "success",
            "message": "Already unmounted"
        })

    await session_handler.terminate_all_sessions()
    # 컨트롤러는 응답을 받으면 바로 파드를 지운다. 그 전에 세션들의 NFS 떼기가 끝나야 한다.
    await session_handler.wait_session_unmounts()

    try:
        workspace_connector.detach_user_pod()
        await state.reset()
        await session_handler.suppress_fallback_release()
        cleanup_ms = int((time.perf_counter() - cleanup_started) * 1000)
        logger.info("[Unmounted] cleanup_ms=%s", cleanup_ms)
        return FormattedJSONResponse({
            "status": "success",
            "message": "Unmounted and reset"
        })
    except Exception as e:
        cleanup_ms = int((time.perf_counter() - cleanup_started) * 1000)
        logger.error("[UnmountFailed] cleanup_ms=%s reason=%r", cleanup_ms, str(e))
        await state.set_error(str(e))
        return FormattedJSONResponse({
            "status": "error",
            "message": str(e)
        })


@app.on_event("startup")
async def startup():
    logger.info("Compute Agent starting...")
    # 잘못된 값이면 첫 세션이 아니라 여기서 멈춘다(파드가 Ready 가 되지 않는다).
    logger.info("Workspace mount mode: %s", workspace_mount_mode())

    if not workspace_connector.setup_ssh_key():
        logger.error("Compute Agent startup failed: SSH key setup was unsuccessful")
        raise RuntimeError("SSH key setup failed")
    await session_handler.start()

    logger.info("Compute Agent ready")

    async def print_newline():
        import sys
        await asyncio.sleep(0.5)
        sys.stdout.write("\n")
        sys.stdout.flush()

    asyncio.create_task(print_newline())


@app.on_event("shutdown")
async def shutdown():
    await session_handler.stop()
    logger.info("Compute Agent stopped")


if __name__ == "__main__":
    import uvicorn

    uvicorn.run(app, host="0.0.0.0", port=HTTP_PORT, access_log=False)
