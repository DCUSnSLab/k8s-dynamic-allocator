"""Record compute, user and controller pod lifecycles while a run is going.

Resource footprint, warm-pod counts and concurrency are computed from these
records after the run. Kubernetes keeps pod events for about an hour and has no
history for deleted pods, so they have to be captured live.

Each (re)connect writes a SNAPSHOT of the current pods and then follows changes
with a watch; a pod missing from a later snapshot was deleted during the gap.
"""

from __future__ import annotations

import asyncio
import json
import re
from datetime import datetime
from pathlib import Path
from typing import Any

from .config import KUBERNETES_NAMESPACE

RECONNECT_DELAY_SECONDS = 2.0
STOP_GRACE_SECONDS = 10.0
# 감시 프로세스를 띄운 뒤 apiserver 에 감시가 붙기를 기다리는 여유. 틈을 메우는 두 번째 목록용이다.
GAP_SNAPSHOT_DELAY_SECONDS = 5.0
STREAM_LIMIT_BYTES = 16 * 1024 * 1024
QUANTITY_RE = re.compile(r"^([0-9.]+)([A-Za-z]*)$")
MEMORY_UNITS = {
    "": 1, "k": 1e3, "M": 1e6, "G": 1e9, "T": 1e12,
    "Ki": 2**10, "Mi": 2**20, "Gi": 2**30, "Ti": 2**40,
}


class PodRecorder:
    def __init__(self, path: Path) -> None:
        self._path = path
        self._file = None
        self._stopping = False
        self._disabled = False
        self._process: asyncio.subprocess.Process | None = None
        self._task: asyncio.Task[None] | None = None

    async def start(self) -> None:
        self._file = self._path.open("a", encoding="utf-8")
        self._task = asyncio.create_task(self._run())

    async def stop(self) -> None:
        """Stop recording. Never raises: the run's own teardown depends on it."""
        self._stopping = True
        self._terminate()
        if self._task is not None:
            try:
                await asyncio.wait_for(asyncio.shield(self._task), timeout=STOP_GRACE_SECONDS)
            except Exception:  # noqa: BLE001 - a stuck or failed recorder must not block teardown
                self._task.cancel()
                await asyncio.gather(self._task, return_exceptions=True)
        # A watch may have started in the gap before the flag was seen.
        self._terminate()
        if self._process is not None and self._process.returncode is None:
            try:
                await asyncio.wait_for(self._process.wait(), timeout=STOP_GRACE_SECONDS)
            except asyncio.TimeoutError:
                self._process.kill()
        if not self._disabled:
            # One last look so pods deleted just before the end are closed off.
            try:
                await self._snapshot()
            except Exception as exc:  # noqa: BLE001 - a missing last sample is acceptable
                print(f"Pod recording final snapshot skipped: {exc}")
        if self._file is not None:
            self._file.close()

    def _terminate(self) -> None:
        if self._process is not None and self._process.returncode is None:
            self._process.terminate()

    async def _run(self) -> None:
        while not self._stopping:
            try:
                await self._snapshot()
                if self._stopping:
                    return
                # 목록을 받은 뒤 감시가 붙기까지의 틈에 지워진 파드는 DELETED 가 오지 않는다.
                # 감시가 붙은 뒤 목록을 한 번 더 받아, 그 틈에 사라진 파드를 다음 재연결(약 30 분 뒤)까지
                # 끌고 가지 않게 한다.
                watch = asyncio.create_task(self._watch())
                await asyncio.sleep(GAP_SNAPSHOT_DELAY_SECONDS)
                if not watch.done() and not self._stopping:
                    await self._snapshot()
                await watch
            except FileNotFoundError:
                print("Pod recording disabled: kubectl not found")
                self._disabled = True
                return
            except Exception as exc:  # noqa: BLE001 - a recorder must not end the run
                if not self._stopping:
                    print(f"Pod recording reconnecting: {exc}")
            if not self._stopping:
                await asyncio.sleep(RECONNECT_DELAY_SECONDS)

    async def _snapshot(self) -> None:
        process = await asyncio.create_subprocess_exec(
            "kubectl", "--namespace", KUBERNETES_NAMESPACE, "get", "pods", "-o", "json",
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        stdout, stderr = await process.communicate()
        if process.returncode != 0:
            raise RuntimeError(stderr.decode(errors="replace").strip())
        pods = [summary for item in json.loads(stdout)["items"] if (summary := pod_summary(item))]
        self._write({"type": "SNAPSHOT", "observed_at": _now(), "pods": pods})

    async def _watch(self) -> None:
        self._process = await asyncio.create_subprocess_exec(
            "kubectl", "--namespace", KUBERNETES_NAMESPACE,
            "get", "pods", "--watch-only", "--output-watch-events", "-o", "json",
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.DEVNULL,
            limit=STREAM_LIMIT_BYTES,
        )
        assert self._process.stdout is not None
        decoder = json.JSONDecoder()
        buffer = ""
        while True:
            chunk = await self._process.stdout.read(65536)
            if not chunk:
                break
            buffer += chunk.decode("utf-8", errors="replace")
            while True:
                buffer = buffer.lstrip()
                if not buffer:
                    break
                try:
                    event, end = decoder.raw_decode(buffer)
                except json.JSONDecodeError:
                    break  # the rest of this object has not arrived yet
                buffer = buffer[end:]
                summary = pod_summary(event.get("object") or {})
                if summary:
                    self._write({"type": event.get("type"), "observed_at": _now(), "pod": summary})
        await self._process.wait()

    def _write(self, record: dict[str, Any]) -> None:
        if self._file is None or self._file.closed:
            return
        self._file.write(json.dumps(record, ensure_ascii=False, sort_keys=True) + "\n")
        self._file.flush()


def pod_summary(pod: dict[str, Any]) -> dict[str, Any] | None:
    metadata = pod.get("metadata") or {}
    labels = metadata.get("labels") or {}
    group = pod_group(labels)
    if group is None:
        return None
    spec = pod.get("spec") or {}
    status = pod.get("status") or {}
    containers = spec.get("containers") or []
    ready_condition = next(
        (c for c in status.get("conditions") or [] if c.get("type") == "Ready"), {}
    )
    owner = next(
        (o for o in metadata.get("ownerReferences") or [] if o.get("controller")), {}
    )
    return {
        "name": metadata.get("name"),
        "uid": metadata.get("uid"),
        "group": group,
        "compute_status": labels.get("compute-status"),
        # 미리 만든 파드(idle)인지 요청 때 만든 파드(request)인지. 이름은 같은 규칙이라
        # 이것으로만 구분된다.
        "origin": (metadata.get("annotations") or {}).get("k8s-dynamic-allocator/origin"),
        "compute_type": labels.get("compute-type"),
        "node": spec.get("nodeName"),
        "phase": status.get("phase"),
        "ready": ready_condition.get("status") == "True",
        # When readiness last changed. A pod handed back for reuse keeps its
        # first Ready time, so this is the only record of how old it is.
        "ready_since": ready_condition.get("lastTransitionTime"),
        "deleting": bool(metadata.get("deletionTimestamp")),
        # Tells who deleted a pod: the controller deletes with a grace of 0, a
        # ReplicaSet with the pod's default (30). Kubernetes Events that would
        # say so expire within about an hour, so it has to be caught here.
        "deletion_grace_seconds": metadata.get("deletionGracePeriodSeconds"),
        # ReplicaSet while a buffer member, nothing once assigned. A pod that
        # gains an owner again was adopted back into the buffer.
        "owner_kind": owner.get("kind"),
        "created_at": metadata.get("creationTimestamp"),
        "cpu_limit": _sum_quantity(containers, "limits", "cpu"),
        "cpu_request": _sum_quantity(containers, "requests", "cpu"),
        "memory_limit": _sum_quantity(containers, "limits", "memory"),
        "memory_request": _sum_quantity(containers, "requests", "memory"),
        # 컨테이너 재시작 수와 마지막 종료 이유(예: shell OOMKilled). 파드가 나중에 지워지면(Idle timeout 등)
        # 상태도 사라지므로 감시하는 동안 남긴다. 재시작이 없으면 0 과 빈 목록이다.
        "restart_count": sum(int(s.get("restartCount") or 0) for s in status.get("containerStatuses") or []),
        "last_terminated": [
            {
                "container": s.get("name"),
                "reason": ((s.get("lastState") or {}).get("terminated") or {}).get("reason"),
                "exit_code": ((s.get("lastState") or {}).get("terminated") or {}).get("exitCode"),
                "finished_at": ((s.get("lastState") or {}).get("terminated") or {}).get("finishedAt"),
            }
            for s in status.get("containerStatuses") or []
            if (s.get("lastState") or {}).get("terminated")
        ],
    }


def pod_group(labels: dict[str, str]) -> str | None:
    if labels.get("app") == "compute-pod":
        return "compute"
    if labels.get("kubessh") == "userpods":
        return "user"
    if labels.get("app") == "controller":
        return "controller"
    return None


def parse_cpu(value: str) -> float:
    text = str(value).strip()
    return float(text[:-1]) / 1000.0 if text.endswith("m") else float(text)


def parse_memory(value: str) -> float:
    match = QUANTITY_RE.match(str(value).strip())
    if not match or match.group(2) not in MEMORY_UNITS:
        raise ValueError(f"unsupported memory quantity: {value!r}")
    return float(match.group(1)) * MEMORY_UNITS[match.group(2)]


def _sum_quantity(containers: list[dict[str, Any]], kind: str, resource: str) -> float | None:
    parse = parse_cpu if resource == "cpu" else parse_memory
    values = [
        ((container.get("resources") or {}).get(kind) or {}).get(resource)
        for container in containers
    ]
    present = [parse(value) for value in values if value is not None]
    return sum(present) if present else None


def _now() -> str:
    return datetime.now().astimezone().isoformat(timespec="milliseconds")
