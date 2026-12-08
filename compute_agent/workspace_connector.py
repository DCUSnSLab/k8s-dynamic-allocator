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
import subprocess
import sys
import shutil
from pathlib import Path
from typing import Any, Optional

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
# 파드 메모리 한도에 잡히므로 디스크로 둔다. 파드를 지우는 방식에서는 파드와 같이 사라진다.
SESSION_TMP_PATH = "/var/lib/kda-session-tmp"
CHROOT_TMPFS_OPTIONS = b"size=64m,mode=755"
DEFAULT_NFS_MOUNT_OPTIONS = "vers=4.1,hard,proto=tcp"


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
    
    def __init__(self) -> None:
        self.user_pod_ip: Optional[str] = None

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

        마운트는 세션마다 만든 mount namespace 안에 있어 프로세스가 끝나면
        커널이 정리하므로, 따로 해제할 대상이 없다.
        """
        self.user_pod_ip = None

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
