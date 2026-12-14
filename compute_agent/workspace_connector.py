"""
Mount Manager (Chroot Version)

- 사용자 작업 공간 원격 마운트(NFS 또는 SSHFS) 및 Mount Namespace 프로세스 격리 모듈
- Target User Pod 파일시스템 바인딩 및 세션 종료 시의 자동 Cleanup 환경 제어

방식은 환경 변수 KDA_WORKSPACE_MOUNT 로 고른다.
- nfs: 사용자 PVC 가 있는 NFS 서버에서 그 사용자 폴더를 직접 mount 한다. 사용자 파드를
  거치지 않으므로 원격 작업의 파일 읽기 쓰기가 사용자 파드 CPU 를 쓰지 않는다.
- sshfs(기본): 사용자 파드의 sshd 로 루트 전체를 mount 한다(이전 방식).
"""

import logging
import os
import re
import signal
import subprocess
import sys
import shutil
import time
from pathlib import Path
from typing import Any, Dict, FrozenSet, List, Optional, Tuple

logger = logging.getLogger(__name__)


CLONE_NEWNS = 0x00020000
MS_REC = 16384
MS_PRIVATE = 262144
MS_BIND = 4096

SUID_PERMISSION = 0o4755
DEFAULT_UID = 1000
DEFAULT_GID = 1000
DEFAULT_USER = "dcuuser"
DEFAULT_HOME = f"/home/{DEFAULT_USER}"

BIND_MOUNT_TARGETS = ["proc", "sys", "dev", "usr/lib/sudo"]

PROC_ROOT = "/proc"
# 좀비(Z)와 사라지는 중(X)인 프로세스는 이미 죽은 것으로 본다
DEAD_PROCESS_STATES = ("Z", "X")
KILL_POLL_SECONDS = 0.05
IPCRM_TIMEOUT_SECONDS = 5
SYSV_IPC_KINDS = ("shm", "msg", "sem")
MOUNTINFO_ESCAPE_RE = re.compile(r"\\([0-7]{3})")

WORKSPACE_MOUNT_NFS = "nfs"
WORKSPACE_MOUNT_SSHFS = "sshfs"

# 사용자 파드가 PVC 하위 폴더를 붙이는 자리와 같게 맞춘다(dcusshk8s/kubessh/pod.py).
# 사용자 파드 이미지는 ubuntu:20.04 의 merged-usr(/lib -> usr/lib)라서 PVC 의 lib 은
# 실제로 /usr/lib 위에 붙는다. 그래서 usr 를 먼저 붙이고 lib 을 usr/lib 에 덮는다.
NFS_BIND_DIRS = [("usr", "usr"), ("lib", "usr/lib"), ("etc", "etc"), ("var", "var"), ("home", "home")]
ROOT_SYMLINKS = {
    "bin": "usr/bin",
    "sbin": "usr/sbin",
    "lib": "usr/lib",
    "lib32": "usr/lib32",
    "lib64": "usr/lib64",
    "libx32": "usr/libx32",
}
ROOT_EMPTY_DIRS = {"root": 0o700, "run": 0o755, "mnt": 0o755, "opt": 0o755, "srv": 0o755, "media": 0o755, "boot": 0o755}

NFS_MOUNT_PATH = "/mnt/nfs"
# 사용자 파드의 /tmp 는 PVC 밖(컨테이너 안)이라 NFS 로는 공유되지 않는다. 연산 파드
# 디스크에 폴더 하나를 두고 이 파드의 세션들이 같이 쓴다. 메모리(tmpfs)에 두면 연산
# 파드 메모리 한도에 잡히므로 디스크로 둔다. 파드를 지우는 방식에서는 파드와 같이 사라지고,
# 파드를 다시 쓰는 방식에서는 반납 정리(clear_session_leftovers)가 비운다.
SESSION_TMP_PATH = "/var/lib/kda-session-tmp"
CHROOT_TMPFS_OPTIONS = b"size=64m,mode=755"
DEFAULT_NFS_MOUNT_OPTIONS = "vers=4.1,hard,proto=tcp"

# 세션 끝 NFS 떼기. 세션 프로세스가 끝나면 커널이 그 mount namespace 를 뒤에서 정리하는데, 정리가 끝나기 전에
# 연산 파드가 지워져 파드 네트워크가 없어지면 NFS 정리 요청(hard 마운트)이 영원히 재시도하며 노드 전체 sync 를
# 막는다(12/09 n1, 재부팅으로만 풀림). 그래서 세션 시작 때 namespace 를 붙잡아 두고, 세션이 끝나면 반납 전에
# 파드 네트워크가 살아 있는 동안 직접 뗀다. 단계마다 이 시간(초)을 넘기면 다음 단계(강제, 지연)로 넘어간다.
DEFAULT_SESSION_UMOUNT_TIMEOUT_SECONDS = 2.0
# 단계: 남은 프로세스 끝내기, 보통 떼기, 강제 떼기(진행 중 요청 중단), 지연 떼기(연결만 끊음)
SESSION_UMOUNT_STEPS = 4


def session_umount_timeout_seconds() -> float:
    value = os.getenv("KDA_SESSION_UMOUNT_TIMEOUT_SECONDS")
    return float(value) if value else DEFAULT_SESSION_UMOUNT_TIMEOUT_SECONDS


def session_umount_budget_seconds() -> float:
    """세션 하나를 떼는 데 걸릴 수 있는 최대 시간(모든 단계가 시간을 다 쓴 경우)."""
    return session_umount_timeout_seconds() * SESSION_UMOUNT_STEPS + 1.0


def workspace_mount_mode() -> str:
    mode = (os.getenv("KDA_WORKSPACE_MOUNT") or WORKSPACE_MOUNT_SSHFS).strip().lower()
    if mode not in (WORKSPACE_MOUNT_NFS, WORKSPACE_MOUNT_SSHFS):
        raise ValueError(f"KDA_WORKSPACE_MOUNT must be nfs or sshfs: {mode}")
    return mode


def user_pvc_export_path(user_pod: str, namespace: str) -> str:
    """사용자 PVC 의 NFS 서버 안 경로.

    StorageClass kda-nfs 의 subDir 규칙 ${pvc.metadata.namespace}/${pvc.metadata.name} 과
    pod.py 의 PVC 이름 규칙({파드 이름}-pvc)으로 정해진다. PV 를 읽지 않으므로 연산 파드에
    클러스터 권한이 필요 없다.
    """
    user_pod = (user_pod or "").strip()
    namespace = (namespace or "").strip()
    if not user_pod or user_pod == "unknown":
        raise ValueError("NFS mount needs the user pod name")
    if not namespace:
        raise ValueError("NFS mount needs the user pod namespace (KDA_NFS_NAMESPACE)")
    for part in (user_pod, namespace):
        if "/" in part or part in (".", ".."):
            raise ValueError(f"invalid path component: {part}")
    return f"/{namespace}/{user_pod}-pvc"


class WorkspaceConnector:
    """
    SSHFS 마운트 및 Namespace 관리자
    """

    CHROOT_PATH = "/mnt/chroot"
    DEV_PATH = "/dev"
    SHM_PATH = "/dev/shm"
    MQUEUE_PATH = "/dev/mqueue"

    def __init__(self) -> None:
        self.user_pod_ip: Optional[str] = None
        # record_dev_entries 가 채우는 정리 검증 기준
        self.dev_entries: Optional[FrozenSet[str]] = None

    def attach_user_pod(self, user_pod_ip: str) -> None:
        """이 Compute Pod가 어느 User Pod를 위한 것인지 기록한다.

        실제 SSHFS 마운트는 세션이 붙을 때 setup_chroot_namespace 안에서
        일어난다. 여기서는 대상만 정해둔다.
        """
        self.user_pod_ip = user_pod_ip

    def setup_ssh_key(self) -> bool:
        """Secret으로 마운트된 SSH 키를 ~/.ssh/id_rsa로 복사하고 권한 설정"""
        try:
            ssh_dir = Path("/root/.ssh")
            ssh_dir.mkdir(parents=True, exist_ok=True)
            
            key_mount_dir = Path("/etc/ssh-key")
            key_file = None
            
            # 마운트된 디렉토리에서 키 파일 검색 (숨김 파일 제외, .pub 제외)
            if key_mount_dir.exists():
                candidates = []
                for f in key_mount_dir.iterdir():
                    if f.is_file() and not f.name.startswith("..") and not f.name.endswith(".pub"):
                        candidates.append(f)
                
                # 우선순위: id_rsa > ssh-privatekey > 그 외
                candidates.sort(key=lambda x: (x.name != 'id_rsa', x.name != 'ssh-privatekey'))
                
                if candidates:
                    key_file = candidates[0]
            
            if key_file and key_file.exists():
                key_dst = ssh_dir / "id_rsa"
                shutil.copy(key_file, key_dst)
                key_dst.chmod(0o600)
                logger.info("SSH key setup completed using %s", key_file.name)
                (ssh_dir / "known_hosts").touch(mode=0o644)
                return True
            else:
                logger.warning("SSH key source not found in %s", key_mount_dir)
                if key_mount_dir.exists():
                    logger.warning("Contents: %s", [f.name for f in key_mount_dir.iterdir()])
                return False
        except Exception as e:
            logger.error("Failed to setup SSH key: %s", e)
            return False

    def detach_user_pod(self) -> None:
        """배정 기록을 지운다.

        마운트는 세션마다 만든 mount namespace 안에 있다. NFS 방식은 세션이 끝날 때
        세션 처리기가 release_session_namespace 로 직접 떼고, SSHFS 방식은 프로세스가
        끝나면 커널이 정리한다. 그래서 여기서 해제할 대상은 없다.
        """
        self.user_pod_ip = None

    @staticmethod
    def _read_mount_namespace(pid: str, proc_root: str = PROC_ROOT) -> Optional[str]:
        """pid 의 mount namespace 식별자. 그새 끝났거나 좀비면 None.

        권한 부족 같은 다른 오류는 올려보낸다. 못 읽은 프로세스를 건너뛰면
        정리 검증이 남은 세션을 놓친다.
        """
        try:
            return os.readlink(os.path.join(proc_root, pid, "ns", "mnt"))
        except (FileNotFoundError, ProcessLookupError):
            return None

    @staticmethod
    def _read_process_state(pid: str, proc_root: str = PROC_ROOT) -> Optional[str]:
        try:
            with open(os.path.join(proc_root, pid, "stat")) as f:
                stat = f.read()
        except (FileNotFoundError, ProcessLookupError):
            return None
        # comm 에 공백이나 괄호가 들어갈 수 있어 마지막 ')' 뒤에서 읽는다
        parts = stat.rsplit(")", 1)
        fields = parts[1].split() if len(parts) == 2 else []
        return fields[0] if fields else None

    @staticmethod
    def find_session_processes(proc_root: str = PROC_ROOT) -> List[int]:
        """Agent 와 다른 mount namespace 에서 살아 있는 프로세스의 pid 목록.

        세션은 무엇보다 먼저 자기 mount namespace 를 만들므로 namespace 가
        곧 사용자 프로세스의 표식이다. chroot 안에서 sudo 로 root 가 될 수
        있어 uid 로는 가릴 수 없다. 세션이 띄운 sshfs 데몬도 여기에 걸린다.
        Pod 가 다른 컨테이너와 PID namespace 를 공유하지 않는다는 전제다.
        """
        own_namespace = WorkspaceConnector._read_mount_namespace("self", proc_root)
        if own_namespace is None:
            # 기준이 없으면 모든 프로세스가 남의 것으로 보인다
            raise OSError("Cannot read the agent's own mount namespace")

        pids = []
        for entry in os.listdir(proc_root):
            if not entry.isdigit():
                continue
            namespace = WorkspaceConnector._read_mount_namespace(entry, proc_root)
            if namespace is None or namespace == own_namespace:
                continue
            state = WorkspaceConnector._read_process_state(entry, proc_root)
            if state is None or state in DEAD_PROCESS_STATES:
                continue
            pids.append(int(entry))
        return sorted(pids)

    @staticmethod
    def kill_session_processes(timeout_seconds: float, proc_root: str = PROC_ROOT) -> Tuple[int, List[int]]:
        """세션 프로세스를 모두 SIGKILL 하고 다 죽을 때까지 기다린다.

        죽이는 사이 새로 fork 된 것까지 잡도록 매번 다시 훑는다.
        (SIGKILL 을 보낸 프로세스 수, 마감까지 살아남은 pid) 를 돌려준다.
        """
        deadline = time.monotonic() + timeout_seconds
        killed = set()
        while True:
            alive = WorkspaceConnector.find_session_processes(proc_root)
            if not alive:
                return len(killed), []
            # 마감이 지났어도 한 번은 보내 본다
            if killed and time.monotonic() >= deadline:
                return len(killed), alive
            for pid in alive:
                try:
                    os.kill(pid, signal.SIGKILL)
                    killed.add(pid)
                except ProcessLookupError:
                    pass
            time.sleep(KILL_POLL_SECONDS)

    @staticmethod
    def _mount_points_under(path: str, proc_root: str = PROC_ROOT) -> List[str]:
        """Agent namespace 에서 path 자신이나 그 아래에 걸린 마운트 지점."""
        prefix = path.rstrip("/") + "/"
        mount_points = []
        with open(os.path.join(proc_root, "self", "mountinfo")) as f:
            for line in f:
                fields = line.split()
                if len(fields) < 5:
                    continue
                # mountinfo 는 공백 등을 \040 같은 8진수로 적는다
                mount_point = MOUNTINFO_ESCAPE_RE.sub(lambda m: chr(int(m.group(1), 8)), fields[4])
                if mount_point == path or mount_point.startswith(prefix):
                    mount_points.append(mount_point)
        return mount_points

    @staticmethod
    def _clear_directory(path: str, proc_root: str = PROC_ROOT) -> None:
        """path 안의 항목을 지운다. 아래에 마운트가 걸린 항목은 건드리지 않는다.

        마운트 너머는 다른 파일시스템이라 지우면 안 된다. 남은 항목은
        정리 검증에서 실패로 드러난다.
        """
        if not os.path.isdir(path):
            return
        mount_points = WorkspaceConnector._mount_points_under(path, proc_root)
        for name in os.listdir(path):
            entry = os.path.join(path, name)
            if any(mp == entry or mp.startswith(entry + "/") for mp in mount_points):
                logger.warning("[Warning] operation=scrub_remove path=%s reason=%r", entry, "mounted")
                continue
            try:
                if os.path.isdir(entry) and not os.path.islink(entry):
                    shutil.rmtree(entry)
                else:
                    os.unlink(entry)
            except FileNotFoundError:
                pass
            except OSError as e:
                logger.warning("[Warning] operation=scrub_remove path=%s reason=%r", entry, str(e))

    @staticmethod
    def _clear_sysv_ipc() -> bool:
        """SysV IPC 객체를 모두 지운다. ipcrm 이 없거나 실패하면 False."""
        if shutil.which("ipcrm") is None:
            return False
        result = subprocess.run(["ipcrm", "--all"], capture_output=True, timeout=IPCRM_TIMEOUT_SECONDS)
        if result.returncode != 0:
            logger.warning(
                "[Warning] operation=scrub_ipcrm reason=%r",
                result.stderr.decode(errors="replace").strip(),
            )
            return False
        return True

    @staticmethod
    def clear_session_leftovers(proc_root: str = PROC_ROOT) -> bool:
        """세션이 자기 mount namespace 밖에 남길 수 있는 것을 지운다.

        /dev 를 통째로 bind 하고 IPC namespace 는 나누지 않으므로 /dev/shm,
        /dev/mqueue 와 SysV IPC 는 다음 사용자와 공유된다. nfs 방식의 세션 /tmp
        (SESSION_TMP_PATH)도 연산 파드 디스크라 같다. /mnt/chroot 는
        agent 쪽에서는 빈 디렉터리여야 하지만, 마운트가 걸려 있으면 그 너머가
        User Pod 의 파일이므로 지우지 않는다. SysV IPC 를 비웠는지 돌려준다.
        """
        WorkspaceConnector._clear_directory(WorkspaceConnector.SHM_PATH, proc_root)
        WorkspaceConnector._clear_directory(WorkspaceConnector.MQUEUE_PATH, proc_root)
        # nfs 방식의 세션 /tmp 는 연산 파드 디스크에 있어 파드를 다시 쓰면 다음 사용자에게 남는다.
        # sshfs 방식에서는 이 폴더가 없어 아무것도 하지 않는다.
        WorkspaceConnector._clear_directory(SESSION_TMP_PATH, proc_root)
        ipc_cleared = WorkspaceConnector._clear_sysv_ipc()
        if not WorkspaceConnector._mount_points_under(WorkspaceConnector.CHROOT_PATH, proc_root):
            WorkspaceConnector._clear_directory(WorkspaceConnector.CHROOT_PATH, proc_root)
        return ipc_cleared

    @staticmethod
    def _is_empty_dir(path: str) -> bool:
        try:
            return not os.listdir(path)
        except FileNotFoundError:
            return True

    @staticmethod
    def _sysv_ipc_empty(proc_root: str = PROC_ROOT) -> bool:
        """SysV IPC 객체가 하나도 남지 않았는지. 각 파일의 첫 줄은 머리글이다.

        ipcrm 이 없거나 일부를 못 지운 경우가 여기서 드러난다. 파일이 없으면
        (커널이 노출하지 않으면) 그 종류는 확인할 수 없어 건너뛴다.
        """
        for kind in SYSV_IPC_KINDS:
            try:
                with open(os.path.join(proc_root, "sysvipc", kind)) as f:
                    lines = f.read().splitlines()
            except FileNotFoundError:
                continue
            if any(line.strip() for line in lines[1:]):
                return False
        return True

    def record_dev_entries(self) -> None:
        """지금의 /dev 최상위 항목을 정리 검증의 기준으로 남긴다 (agent 시작 시)."""
        self.dev_entries = frozenset(os.listdir(self.DEV_PATH))

    def _dev_unchanged(self) -> bool:
        """/dev 최상위 항목이 기준과 같은지.

        세션은 /dev 를 bind 하므로 sudo 로 만든 항목이 agent 의 /dev 에 남는다.
        무엇이 지워도 되는 것인지 가릴 수 없어 지우지 않고 실패로 돌린다.
        그러면 Pod 는 재사용되지 않고 삭제된다. 기준이 없으면 비교할 수 없어
        실패다.
        """
        if self.dev_entries is None:
            return False
        current = frozenset(os.listdir(self.DEV_PATH))
        if current == self.dev_entries:
            return True
        logger.warning(
            "[Warning] operation=scrub_check check=dev_unchanged added=%s removed=%s",
            ",".join(sorted(current - self.dev_entries)) or "-",
            ",".join(sorted(self.dev_entries - current)) or "-",
        )
        return False

    def scrub_checks(self, proc_root: str = PROC_ROOT) -> Dict[str, bool]:
        """정리 뒤 다음 사용자에게 넘겨도 되는지 항목별로 확인한다."""
        return {
            "no_session_processes": not self.find_session_processes(proc_root),
            "chroot_unmounted": not self._mount_points_under(self.CHROOT_PATH, proc_root),
            "chroot_empty": self._is_empty_dir(self.CHROOT_PATH),
            "dev_shm_empty": self._is_empty_dir(self.SHM_PATH),
            "dev_mqueue_empty": self._is_empty_dir(self.MQUEUE_PATH),
            "session_tmp_empty": self._is_empty_dir(SESSION_TMP_PATH),
            "sysv_ipc_empty": self._sysv_ipc_empty(proc_root),
            "dev_unchanged": self._dev_unchanged(),
        }
    def hold_session_namespace(pid: int) -> Optional[int]:
        """세션 프로세스의 mount namespace 를 붙잡는다(NFS 방식만). 붙잡은 파일 번호를 돌려준다.

        이 파일이 열려 있는 동안은 세션 프로세스가 끝나도 namespace 와 그 안의 마운트가
        남는다. 그래서 커널이 뒤에서 정리하지 않고, release_session_namespace 가 뗀다.
        """
        if workspace_mount_mode() != WORKSPACE_MOUNT_NFS:
            return None
        return os.open(f"/proc/{pid}/ns/mnt", os.O_RDONLY)

    @staticmethod
    def release_session_namespace(ns_fd: int) -> dict:
        """붙잡은 세션 namespace 의 마운트를 모두 떼고 파일을 닫는다(막히는 호출, 스레드에서 부른다).

        1. 그 namespace 에 남은 프로세스(세션 뒤에 남은 백그라운드 등)를 끝낸다. 남아 있으면 뗄 수 없다.
        2. 보통 떼기: chroot 아래 전부(NFS bind, proc, tmp 등)와 NFS 마운트. 위임이 꺼져 있고 열린 파일이
           없으면 서버와 몇 번 주고받고 끝난다.
        3. 시간 안에 안 끝나거나 NFS 가 남으면 강제 떼기(umount -f, 진행 중인 NFS 요청을 실패로 끝낸다).
        4. 그래도 남으면 지연 떼기(umount -l). 연결만 끊고 정리는 커널이 뒤에서 하므로 위험이 남는다(경고 로그).
        """
        timeout = session_umount_timeout_seconds()
        result = {"status": "ok", "killed": 0}
        try:
            result["killed"] = WorkspaceConnector._kill_namespace_processes(ns_fd, timeout)
            chroot = WorkspaceConnector.CHROOT_PATH
            no_nfs_left = '! grep -q " nfs4 " /proc/self/mounts'
            steps = [
                ("ok", f"umount -R {chroot} 2>/dev/null; umount -a -t nfs4; {no_nfs_left}"),
                ("forced", f"umount -a -f -t nfs4; umount -R {chroot} 2>/dev/null; {no_nfs_left}"),
                ("lazy", f"umount -R -l {chroot} 2>/dev/null; umount -a -l -t nfs4; {no_nfs_left}"),
            ]
            for status, script in steps:
                if WorkspaceConnector._run_in_namespace(ns_fd, script, timeout):
                    result["status"] = status
                    break
            else:
                result["status"] = "failed"
        finally:
            os.close(ns_fd)
        return result

    @staticmethod
    def _kill_namespace_processes(ns_fd: int, timeout: float) -> int:
        """붙잡은 namespace 안에 남은 프로세스를 SIGKILL 로 끝내고, 시간 안에서 사라질 때까지 기다린다."""
        target = os.fstat(ns_fd)

        def members() -> list:
            pids = []
            for name in os.listdir("/proc"):
                if not name.isdigit():
                    continue
                try:
                    st = os.stat(f"/proc/{name}/ns/mnt")
                except OSError:
                    continue
                if (st.st_dev, st.st_ino) == (target.st_dev, target.st_ino):
                    pids.append(int(name))
            return pids

        pids = members()
        for pid in pids:
            try:
                os.kill(pid, signal.SIGKILL)
            except OSError:
                pass
        deadline = time.monotonic() + timeout
        while pids and members() and time.monotonic() < deadline:
            time.sleep(0.05)
        return len(pids)

    @staticmethod
    def _run_in_namespace(ns_fd: int, script: str, timeout: float) -> bool:
        """붙잡은 namespace 안에서 sh 스크립트를 돌린다. 시간 안에 종료 코드 0 이면 True.

        시간을 넘기면 프로세스 묶음째 SIGKILL 한다(NFS 대기는 SIGKILL 로 풀린다). 그래도 안 끝나면
        기다리지 않고 넘어간다.
        """
        proc = subprocess.Popen(
            ["nsenter", f"--mount=/proc/self/fd/{ns_fd}", "sh", "-c", script],
            pass_fds=(ns_fd,),
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            start_new_session=True,
        )
        try:
            return proc.wait(timeout=timeout) == 0
        except subprocess.TimeoutExpired:
            try:
                os.killpg(proc.pid, signal.SIGKILL)
            except OSError:
                pass
            try:
                proc.wait(timeout=1)
            except subprocess.TimeoutExpired:
                pass
            return False

    @staticmethod
    def _create_mount_namespace(libc: Any) -> None:
        if libc.unshare(CLONE_NEWNS) != 0:
            raise OSError("Failed to create mount namespace")
        if libc.mount(b"none", b"/", b"none", MS_REC | MS_PRIVATE, None) != 0:
            raise OSError("Failed to set mount propagation to private")

    @staticmethod
    def _mount_sshfs(user_pod_ip: str) -> None:
        os.makedirs(WorkspaceConnector.CHROOT_PATH, exist_ok=True)
        sshfs_result = subprocess.run(
            [
                "sshfs",
                f"{DEFAULT_USER}@{user_pod_ip}:/",
                WorkspaceConnector.CHROOT_PATH,
                "-o", "allow_other,suid,StrictHostKeyChecking=no,UserKnownHostsFile=/dev/null",
                "-o", "sftp_server=/usr/bin/sudo /usr/lib/openssh/sftp-server",
            ],
            capture_output=True,
        )
        if sshfs_result.returncode != 0:
            raise OSError(f"Failed to mount SSHFS from {user_pod_ip}: {sshfs_result.stderr.decode(errors='replace')}")

    @staticmethod
    def _mount_nfs(user_pod: str) -> None:
        """사용자 PVC 폴더를 NFS 서버에서 NFS_MOUNT_PATH 에 붙인다(이 세션의 mount namespace 안)."""
        server = (os.getenv("KDA_NFS_SERVER") or "").strip()
        if not server:
            raise OSError("KDA_NFS_SERVER is not set")
        export_path = user_pvc_export_path(user_pod, os.getenv("KDA_NFS_NAMESPACE") or "")
        options = (os.getenv("KDA_NFS_MOUNT_OPTIONS") or DEFAULT_NFS_MOUNT_OPTIONS).strip()

        os.makedirs(NFS_MOUNT_PATH, exist_ok=True)
        nfs_result = subprocess.run(
            ["mount", "-t", "nfs4", "-o", options, f"{server}:{export_path}", NFS_MOUNT_PATH],
            capture_output=True,
        )
        if nfs_result.returncode != 0:
            raise OSError(
                f"Failed to mount NFS {server}:{export_path}: {nfs_result.stderr.decode(errors='replace')}"
            )

    @staticmethod
    def _assemble_nfs_root(libc: Any) -> None:
        """사용자 파드와 같은 루트 모양을 CHROOT_PATH 에 만든다.

        루트 골격은 작은 tmpfs 로 두고, 사용자 PVC 의 폴더만 NFS 에서 bind 한다.
        나머지(proc, sys, dev, sudo, hosts, apt)는 이전 방식과 같은 단계가 이어서 붙인다.
        """
        root = WorkspaceConnector.CHROOT_PATH
        os.makedirs(root, exist_ok=True)
        if libc.mount(b"tmpfs", root.encode("utf-8"), b"tmpfs", 0, CHROOT_TMPFS_OPTIONS) != 0:
            raise OSError("Failed to mount tmpfs for the chroot skeleton")

        for source, target in NFS_BIND_DIRS:
            src = os.path.join(NFS_MOUNT_PATH, source)
            dst = os.path.join(root, target)
            if not os.path.isdir(src):
                raise OSError(f"user PVC folder missing on NFS: {source}")
            os.makedirs(dst, exist_ok=True)
            if libc.mount(src.encode("utf-8"), dst.encode("utf-8"), b"none", MS_BIND, None) != 0:
                raise OSError(f"Failed to bind NFS folder {source} -> {target}")

        for name, link_target in ROOT_SYMLINKS.items():
            os.symlink(link_target, os.path.join(root, name))

        for name, mode in ROOT_EMPTY_DIRS.items():
            path = os.path.join(root, name)
            os.makedirs(path, exist_ok=True)
            os.chmod(path, mode)

        os.makedirs(SESSION_TMP_PATH, exist_ok=True)
        os.chmod(SESSION_TMP_PATH, 0o1777)
        chroot_tmp = os.path.join(root, "tmp")
        os.makedirs(chroot_tmp, exist_ok=True)
        if libc.mount(SESSION_TMP_PATH.encode("utf-8"), chroot_tmp.encode("utf-8"), b"none", MS_BIND, None) != 0:
            raise OSError("Failed to bind the session /tmp")

    @staticmethod
    def _setup_secure_sudo(libc: Any) -> None:
        secure_bin_path = "/tmp/secure_bin"
        if os.path.exists(secure_bin_path):
            shutil.rmtree(secure_bin_path)
        os.makedirs(secure_bin_path, exist_ok=True)

        local_sudo = "/usr/bin/sudo"
        target_sudo_tmp = f"{secure_bin_path}/sudo"

        if os.path.exists(local_sudo):
            shutil.copy(local_sudo, target_sudo_tmp)
            os.chmod(target_sudo_tmp, SUID_PERMISSION)

        final_sudo_target_str = f"{WorkspaceConnector.CHROOT_PATH}/usr/bin/sudo"
        final_sudo_target = final_sudo_target_str.encode('utf-8')

        if not os.path.exists(final_sudo_target):
            open(final_sudo_target, 'a').close()

        safe_sudo_src = target_sudo_tmp.encode('utf-8')
        if libc.mount(safe_sudo_src, final_sudo_target, b"none", MS_BIND, None) != 0:
            logger.warning("Failed to bind mount secure sudo")

        remount_result = subprocess.run(
            ["mount", "-o", "remount,bind,suid", final_sudo_target_str],
            capture_output=True,
        )
        if remount_result.returncode != 0:
            logger.warning("Failed to remount secure sudo with suid")

    @staticmethod
    def _bind_mount_filesystems(libc: Any) -> None:
        for d in BIND_MOUNT_TARGETS:
            src = f"/{d}".encode('utf-8')
            target = f"{WorkspaceConnector.CHROOT_PATH}/{d}".encode('utf-8')
            source_path = f"/{d}"

            if not os.path.exists(source_path):
                logger.warning("Source %s not found, skipping bind mount", d)
                continue

            if not os.path.exists(target):
                if os.path.isdir(source_path):
                    os.makedirs(target, exist_ok=True)
                else:
                    parent = os.path.dirname(target)
                    if not os.path.exists(parent):
                        os.makedirs(parent, exist_ok=True)
                    open(target, 'a').close()

            if libc.mount(src, target, b"none", MS_BIND | MS_REC, None) != 0:
                raise OSError(f"Failed to bind mount {d}")

    @staticmethod
    def _fix_hostname(libc: Any) -> None:
        try:
            chroot_hosts = f"{WorkspaceConnector.CHROOT_PATH}/etc/hosts"
            temp_hosts = "/tmp/hosts_overlay"

            hosts_content = ""
            if os.path.exists(chroot_hosts):
                with open(chroot_hosts, 'r') as f:
                    hosts_content = f.read()

            current_hostname = os.uname().nodename
            if current_hostname not in hosts_content:
                hosts_content += f"\n127.0.0.1\t{current_hostname}\n"

            with open(temp_hosts, 'w') as f:
                f.write(hosts_content)

            if libc.mount(temp_hosts.encode('utf-8'), chroot_hosts.encode('utf-8'), b"none", MS_BIND, None) != 0:
                logger.warning("Failed to bind mount overlay hosts file")
        except Exception as e:
            logger.warning("Failed to setup hosts overlay: %s", e)

    @staticmethod
    def _fix_apt_sandbox() -> None:
        try:
            apt_conf_d = f"{WorkspaceConnector.CHROOT_PATH}/etc/apt/apt.conf.d"
            apt_conf_file = f"{apt_conf_d}/99nosandbox"
            if os.path.exists(apt_conf_d):
                with open(apt_conf_file, 'w') as f:
                    f.write('APT::Sandbox::User "root";\n')
        except Exception as e:
            logger.warning("Failed to setup apt sandbox config: %s", e)

    @staticmethod
    def _enter_chroot_and_drop_privileges(cwd: str) -> None:
        os.chroot(WorkspaceConnector.CHROOT_PATH)

        try:
            os.chdir(cwd)
        except (FileNotFoundError, PermissionError):
            os.chdir(DEFAULT_HOME)

        os.setgid(DEFAULT_GID)
        os.setuid(DEFAULT_UID)

        os.environ["HOME"] = DEFAULT_HOME
        os.environ["USER"] = DEFAULT_USER

    @staticmethod
    def setup_chroot_namespace(user_pod_ip: str, cwd: str = DEFAULT_HOME, user_pod: str = "") -> None:
        """
        Mount Namespace 생성 기반 User Pod 대상 격리 마운트 (Chroot)

        - 호출 시점: Subprocess 생성 시 preexec_fn
        - 영향 범위: 호스트(부모)가 아닌 분기된 자식 세션 프로세스의 네임스페이스 한정
        - nfs 방식은 user_pod(사용자 파드 이름)로 PVC 경로를 정하고, sshfs 방식은 user_pod_ip 로 붙는다.
        """
        try:
            import ctypes
            libc = ctypes.CDLL(None)

            mode = workspace_mount_mode()
            WorkspaceConnector._create_mount_namespace(libc)
            if mode == WORKSPACE_MOUNT_NFS:
                WorkspaceConnector._mount_nfs(user_pod)
                WorkspaceConnector._assemble_nfs_root(libc)
            else:
                WorkspaceConnector._mount_sshfs(user_pod_ip)
            WorkspaceConnector._bind_mount_filesystems(libc)
            WorkspaceConnector._setup_secure_sudo(libc)
            WorkspaceConnector._fix_hostname(libc)
            WorkspaceConnector._fix_apt_sandbox()
            WorkspaceConnector._enter_chroot_and_drop_privileges(cwd)

        except Exception as e:
            print(f"Error in setup_chroot_namespace: {e}", file=sys.stderr)
            sys.exit(1)
