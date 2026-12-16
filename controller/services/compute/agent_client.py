"""HTTP client for compute-agent mount and unmount endpoints."""

import os
from types import TracebackType
from typing import Dict, Optional, Type

import httpx


AGENT_PORT = int(os.getenv("COMPUTE_AGENT_PORT") or os.getenv("COMPUTE_AGENT_HTTP_PORT", "8080"))


def _env_float(name: str, default: float) -> float:
    try:
        return float(os.getenv(name, default))
    except (TypeError, ValueError):
        return float(default)


DEFAULT_AGENT_TIMEOUT = _env_float("COMPUTE_AGENT_TIMEOUT_SECONDS", 30.0)
MOUNT_TIMEOUT = _env_float("COMPUTE_AGENT_MOUNT_TIMEOUT_SECONDS", DEFAULT_AGENT_TIMEOUT)
UNMOUNT_TIMEOUT = _env_float("COMPUTE_AGENT_UNMOUNT_TIMEOUT_SECONDS", DEFAULT_AGENT_TIMEOUT)

# 요청을 받을 파드의 이름. 에이전트는 이름이 자기와 다르면 거절한다(compute_agent/agent.py). 지워진
# 파드 앞으로 보낸 요청이 연결을 못 맺고 매달려 있다가 같은 IP 를 받은 새 파드에 닿아도 새 주인의 세션을
# 건드리지 못하게 한다.
TARGET_POD_HEADER = "X-Compute-Pod"


class ComputeAgentError(Exception):
    """Raised when compute-agent HTTP communication fails."""


class ComputeAgent:
    """Compute-agent HTTP client for /mount and /unmount."""

    def __init__(self, pod_ip: str, pod_name: Optional[str] = None) -> None:
        self.pod_ip = pod_ip
        self.pod_name = pod_name
        self.base_url = f"http://{pod_ip}:{AGENT_PORT}"
        headers = {TARGET_POD_HEADER: pod_name} if pod_name else None
        self.client = httpx.Client(timeout=DEFAULT_AGENT_TIMEOUT, headers=headers)

    def close(self) -> None:
        self.client.close()

    def __enter__(self) -> "ComputeAgent":
        return self

    def __exit__(
        self,
        exc_type: Optional[Type[BaseException]],
        exc: Optional[BaseException],
        tb: Optional[TracebackType],
    ) -> None:
        self.close()

    def mount(
        self,
        user_pod_ip: str,
        command: str,
        user_pod: Optional[str] = None,
        timeout: float = MOUNT_TIMEOUT,
    ) -> Dict:
        payload: Dict = {
            "user_pod_ip": user_pod_ip,
            "command": command,
        }
        if user_pod:
            payload["user_pod"] = user_pod

        try:
            response = self.client.post(f"{self.base_url}/mount", json=payload, timeout=timeout)
            response.raise_for_status()
            return response.json()
        except httpx.HTTPError as exc:
            raise ComputeAgentError(f"mount failed: {exc}") from exc

    def unmount(self, timeout: float = UNMOUNT_TIMEOUT) -> Dict:
        try:
            response = self.client.post(f"{self.base_url}/unmount", timeout=timeout)
            response.raise_for_status()
            return response.json()
        except httpx.HTTPError as exc:
            raise ComputeAgentError(f"unmount failed: {exc}") from exc
