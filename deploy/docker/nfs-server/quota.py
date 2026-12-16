#!/usr/bin/env python3
"""사용자 폴더마다 XFS 폴더별 한도(project quota)를 PVC 요청 크기로 건다.

사용자 폴더(데이터 디스크/exports/네임스페이스/PVC 이름)는 csi-driver-nfs 가 PVC 를 만들 때 만들고
크기는 신경 쓰지 않는다. 사용자는 모두 같은 uid 라 파일 주인으로는 누구 것인지 가를 수 없으므로,
폴더에 번호를 찍고(안의 파일과 앞으로 생길 파일이 모두 물려받음) 그 번호의 한도를 PVC 크기로 건다.
XFS 는 root(sudo) 쓰기도 한도에서 막는다. 넘으면 쓰기가 "No space left on device" 로 실패하고,
사용자 쪽 df 는 그 폴더의 한도를 전체 크기로 보인다.

번호는 서버 디스크에서만 바꿀 수 있다(NFS 로 붙은 쪽은 못 바꿈). 그래서 서버 파드 안에서 돈다.
- 몇 초마다 폴더 목록만 본다(로컬). 새 폴더가 있을 때만 API 로 PVC 크기를 읽는다.
- 몇 분마다 한 번 모든 폴더를 PVC 와 맞춘다(크기가 바뀐 PVC, 앞에서 PVC 가 없던 폴더).
"""

import fcntl
import json
import math
import os
import re
import ssl
import struct
import subprocess
import time
import urllib.request

DATA_MOUNT = os.environ.get("NFS_DATA_MOUNT", "/srv/kda-nfs")
EXPORT_DIR = os.path.join(DATA_MOUNT, "exports")
INTERVAL_SECONDS = float(os.environ.get("NFS_QUOTA_INTERVAL_SECONDS", "5"))
RESYNC_SECONDS = float(os.environ.get("NFS_QUOTA_RESYNC_SECONDS", "300"))
SERVICE_ACCOUNT = "/var/run/secrets/kubernetes.io/serviceaccount"

# struct fsxattr 를 읽는 ioctl(_IOR('X', 31, 28 바이트))과 상속 표시
FS_IOC_FSGETXATTR = 0x801C581F
FS_XFLAG_PROJINHERIT = 0x00000200

QUANTITY = re.compile(r"^([0-9]+(?:\.[0-9]+)?)([A-Za-z]*)$")
QUANTITY_UNITS = {
    "": 1,
    "Ki": 2 ** 10, "Mi": 2 ** 20, "Gi": 2 ** 30, "Ti": 2 ** 40, "Pi": 2 ** 50, "Ei": 2 ** 60,
    "k": 10 ** 3, "M": 10 ** 6, "G": 10 ** 9, "T": 10 ** 12, "P": 10 ** 15, "E": 10 ** 18,
}


def log(message):
    print(f"[kda-nfs-quota] {message}", flush=True)


def quantity_to_bytes(value):
    """쿠버네티스 크기 표기(10Gi, 500M 등)를 바이트로. 모르는 표기는 None."""
    match = QUANTITY.match(str(value).strip())
    if not match or match.group(2) not in QUANTITY_UNITS:
        return None
    return int(float(match.group(1)) * QUANTITY_UNITS[match.group(2)])


def read_project(path):
    """폴더의 번호와 상속 표시 여부."""
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        raw = fcntl.ioctl(fd, FS_IOC_FSGETXATTR, bytes(28))
    finally:
        os.close(fd)
    xflags, _extsize, _nextents, projid, _cowextsize = struct.unpack("5I", raw[:20])
    return projid, bool(xflags & FS_XFLAG_PROJINHERIT)


def xfs_quota(command):
    return subprocess.run(
        ["xfs_quota", "-x", "-c", command, DATA_MOUNT],
        check=True, capture_output=True, text=True,
    ).stdout


def read_hard_limits():
    """번호마다 지금 걸린 한도(KiB). report 의 줄은 '#번호 사용 soft hard ...' 꼴이다."""
    limits = {}
    for line in xfs_quota("report -p -N -b").splitlines():
        match = re.match(r"^#(\d+)\s+\d+\s+\d+\s+(\d+)", line.strip())
        if match:
            limits[int(match.group(1))] = int(match.group(2))
    return limits


def list_pvc_sizes(namespace):
    """네임스페이스의 PVC 이름 -> 요청 크기(바이트)."""
    host = os.environ["KUBERNETES_SERVICE_HOST"]
    port = os.environ.get("KUBERNETES_SERVICE_PORT", "443")
    with open(os.path.join(SERVICE_ACCOUNT, "token"), "r", encoding="utf-8") as handle:
        token = handle.read().strip()
    context = ssl.create_default_context(cafile=os.path.join(SERVICE_ACCOUNT, "ca.crt"))
    request = urllib.request.Request(
        f"https://{host}:{port}/api/v1/namespaces/{namespace}/persistentvolumeclaims",
        headers={"Authorization": f"Bearer {token}"},
    )
    with urllib.request.urlopen(request, context=context, timeout=10) as response:
        body = json.load(response)
    sizes = {}
    for item in body.get("items", []):
        name = item["metadata"]["name"]
        requested = item.get("spec", {}).get("resources", {}).get("requests", {}).get("storage")
        size = quantity_to_bytes(requested) if requested else None
        if size:
            sizes[name] = size
    return sizes


def user_folders():
    """(네임스페이스, PVC 이름, 경로) 목록. csi-driver-nfs 의 subDir 규칙과 같은 두 단계 폴더."""
    folders = []
    if not os.path.isdir(EXPORT_DIR):
        return folders
    for namespace in sorted(os.listdir(EXPORT_DIR)):
        namespace_dir = os.path.join(EXPORT_DIR, namespace)
        if namespace.startswith(".") or not os.path.isdir(namespace_dir):
            continue
        for name in sorted(os.listdir(namespace_dir)):
            path = os.path.join(namespace_dir, name)
            if not name.startswith(".") and os.path.isdir(path):
                folders.append((namespace, name, path))
    return folders


class QuotaKeeper:
    def __init__(self):
        self.seen = set()
        self.limits = read_hard_limits()
        # 새 번호는 이미 쓰인 번호(한도가 걸린 번호, 폴더에 찍힌 번호) 다음부터 준다.
        used = list(self.limits) + [read_project(path)[0] for _ns, _name, path in user_folders()]
        self.next_id = max([0] + used) + 1
        # 시작하자마자 모든 폴더를 PVC 와 맞춘다.
        self.last_resync = float("-inf")
        self.last_error_log = float("-inf")

    def run_once(self):
        folders = user_folders()
        now = time.monotonic()
        resync = now - self.last_resync >= RESYNC_SECONDS
        targets = folders if resync else [f for f in folders if f[2] not in self.seen]
        if not targets:
            return
        try:
            sizes = {ns: list_pvc_sizes(ns) for ns in sorted({f[0] for f in targets})}
        except Exception as exc:
            # API 를 못 읽으면 이번에는 아무 것도 찍지 않고 다음 바퀴에 다시 본다(로그는 1분에 한 번).
            if now - self.last_error_log >= 60:
                log(f"cannot read PVC sizes, will retry: {exc}")
                self.last_error_log = now
            return
        for namespace, name, path in targets:
            size = sizes.get(namespace, {}).get(name)
            if size is None:
                if path not in self.seen:
                    log(f"no PVC for {namespace}/{name}, leaving it without a limit")
            else:
                self.apply(namespace, name, path, size)
            self.seen.add(path)
        if resync:
            self.last_resync = now

    def apply(self, namespace, name, path, size):
        projid, inherit = read_project(path)
        if projid == 0 or not inherit:
            if projid == 0:
                projid = self.next_id
            # -s 는 폴더를 먼저 표시하고 안을 훑으므로 훑는 동안 새로 생긴 파일도 번호를 물려받는다.
            xfs_quota(f"project -s -p {path} {projid}")
            log(f"project {projid} set on {namespace}/{name}")
        self.next_id = max(self.next_id, projid + 1)
        want_kib = math.ceil(size / 1024)
        if self.limits.get(projid) != want_kib:
            xfs_quota(f"limit -p bhard={want_kib}k {projid}")
            self.limits[projid] = want_kib
            log(f"limit {want_kib} KiB on {namespace}/{name} (project {projid})")


def main():
    keeper = QuotaKeeper()
    log(f"watching {EXPORT_DIR} every {INTERVAL_SECONDS:g}s, full resync every {RESYNC_SECONDS:g}s")
    while True:
        try:
            keeper.run_once()
        except Exception as exc:
            log(f"error: {exc}")
        time.sleep(INTERVAL_SECONDS)


if __name__ == "__main__":
    main()
