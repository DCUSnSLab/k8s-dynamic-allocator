"""연산 파드에 보내는 요청에 대상 파드 이름을 싣는다.

파드 IP 는 파드가 지워지면 몇 초 만에 새 파드에 다시 배정된다. 지워진 파드 앞으로 보낸 /unmount 가
연결을 못 맺은 채 매달려 있다가 같은 IP 를 받은 새 파드에 닿으면 새 주인의 세션을 끊었다(12/15,
12/16 실험 2, 세션 강제 종료 2건). 에이전트는 이름이 자기와 다르면 거절하고(compute_agent/agent.py),
여기서는 컨트롤러가 이름을 빠짐없이 싣는지 본다.
  - 이름을 주면 모든 요청 머리글에 실리고, 주지 않으면 싣지 않는다(옛 동작).
  - 반납의 /unmount 는 반납하는 파드의 이름을 싣는다.
  - 할당의 /mount 도 그 파드의 이름으로 부른다.
"""

import importlib.util
import sys
import types
import unittest
from pathlib import Path
from unittest.mock import patch

import test_cleanup_race as race

ROOT = Path(__file__).resolve().parents[1]


class FakeHttpClient:
    """httpx.Client 대신. 만든 인자와 보낸 요청을 남긴다."""

    created = []

    def __init__(self, timeout=None, headers=None):
        self.headers = dict(headers or {})
        self.posts = []
        FakeHttpClient.created.append(self)

    def post(self, url, json=None, timeout=None):
        self.posts.append(url)
        return types.SimpleNamespace(
            status_code=200, raise_for_status=lambda: None, json=lambda: {"status": "success"}
        )

    def close(self):
        pass


def load_agent_client():
    httpx = types.ModuleType("httpx")
    httpx.Client = FakeHttpClient
    httpx.HTTPError = type("HTTPError", (Exception,), {})
    name = "controller.services.compute.agent_client"
    with patch.dict(sys.modules, {"httpx": httpx}):
        spec = importlib.util.spec_from_file_location(name, ROOT / "services" / "compute" / "agent_client.py")
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
    return module


agent_client = load_agent_client()


class AgentClientHeaderTests(unittest.TestCase):
    def setUp(self):
        FakeHttpClient.created.clear()

    def test_pod_name_goes_with_every_request(self):
        with agent_client.ComputeAgent("10.0.0.1", "compute-general-a") as agent:
            agent.unmount()
            agent.mount("10.0.0.2", "true", "ssh-u1")
        client = FakeHttpClient.created[-1]
        self.assertEqual(client.headers, {agent_client.TARGET_POD_HEADER: "compute-general-a"})
        self.assertEqual(client.posts, ["http://10.0.0.1:8080/unmount", "http://10.0.0.1:8080/mount"])

    def test_without_pod_name_nothing_is_added(self):
        with agent_client.ComputeAgent("10.0.0.1") as agent:
            agent.unmount()
        self.assertEqual(FakeHttpClient.created[-1].headers, {})


class RecordingAgent:
    """releaser 가 부르는 ComputeAgent 대신. 받은 IP 와 이름을 남긴다."""

    calls = []

    def __init__(self, pod_ip, pod_name=None):
        RecordingAgent.calls.append((pod_ip, pod_name))

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def unmount(self, **kwargs):
        return {"status": "success"}

    def scrub(self, **kwargs):
        return {"status": "success"}


class PodWithIp(race.PodApi):
    """IP 를 가진 파드. 반납은 브랜치에 따라 get_pod_ip 나 읽은 파드의 status.pod_ip 로 IP 를 얻는다."""

    def get_pod_ip(self, name):
        return "10.0.0.9"

    def _read(self, name, namespace, _request_timeout=None):
        pod = super()._read(name, namespace, _request_timeout)
        pod.status.pod_ip = "10.0.0.9"
        return pod


class ReleaseSendsPodNameTests(unittest.TestCase):
    def setUp(self):
        RecordingAgent.calls.clear()

    def test_unmount_names_the_pod_being_released(self):
        pod = PodWithIp(status="assigned")
        release_globals = race.ComputeReleaser._release.__globals__
        with patch.dict(release_globals, {"ComputeAgent": RecordingAgent}):
            race.releaser_for(pod).release_compute_pod("pod-a")
        self.assertTrue(RecordingAgent.calls)
        self.assertEqual(set(RecordingAgent.calls), {("10.0.0.9", "pod-a")})


class MountSendsPodNameTests(unittest.TestCase):
    def test_mount_call_names_the_pod(self):
        source = (ROOT / "services" / "compute" / "allocator.py").read_text(encoding="utf-8")
        self.assertIn("ComputeAgent(compute_pod_ip, compute_pod)", source)
        self.assertNotIn("ComputeAgent(compute_pod_ip)", source)


if __name__ == "__main__":
    unittest.main()
