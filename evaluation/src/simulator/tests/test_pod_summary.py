"""pod_summary 가 컨테이너 재시작 수와 마지막 종료 이유를 남기는지(12/01, Baseline OOM 기록)."""
import unittest

from kda_simulator.pod_watch import pod_summary


def _user_pod(container_statuses):
    return {
        "metadata": {"name": "ssh-test1", "uid": "u1", "labels": {"kubessh": "userpods"}},
        "spec": {"nodeName": "n1-k8s", "containers": [{"name": "shell", "resources": {"limits": {"cpu": "1", "memory": "2Gi"}}}]},
        "status": {"phase": "Running", "containerStatuses": container_statuses},
    }


class PodSummaryRestartTest(unittest.TestCase):
    def test_oom_restart_is_recorded(self):
        pod = _user_pod([
            {
                "name": "shell",
                "restartCount": 2,
                "lastState": {"terminated": {"reason": "OOMKilled", "exitCode": 137, "finishedAt": "2026-11-30T22:03:09Z"}},
            }
        ])
        summary = pod_summary(pod)
        self.assertEqual(summary["restart_count"], 2)
        self.assertEqual(summary["last_terminated"], [
            {"container": "shell", "reason": "OOMKilled", "exit_code": 137, "finished_at": "2026-11-30T22:03:09Z"}
        ])

    def test_no_restart(self):
        summary = pod_summary(_user_pod([{"name": "shell", "restartCount": 0, "lastState": {}}]))
        self.assertEqual(summary["restart_count"], 0)
        self.assertEqual(summary["last_terminated"], [])

    def test_missing_status(self):
        pod = _user_pod([])
        del pod["status"]["containerStatuses"]
        summary = pod_summary(pod)
        self.assertEqual(summary["restart_count"], 0)
        self.assertEqual(summary["last_terminated"], [])


if __name__ == "__main__":
    unittest.main()
