#!/bin/sh
# 커널 nfsd 로 EXPORT_ROOT 를 NFSv4 로만 내보낸다.
#
# 사용자 폴더(EXPORT_ROOT/네임스페이스/PVC 이름)는 csi-driver-nfs 가 PVC 를 만들 때 만든다.
# 여기서는 내보내기와 nfsd, mountd 만 띄운다.
set -eu

EXPORT_ROOT="${NFS_EXPORT_ROOT:-/exports}"
THREADS="${NFSD_THREADS:-8}"
# no_root_squash: 사용자 파드 init 이 root 로 cp -a(소유자 유지)하고, sudo, apt, 연산 쪽 sudo 가
# root 로 쓴다. async: sync 면 작은 파일 만들기가 파일마다 디스크 기록을 기다린다.
EXPORT_OPTIONS="${NFS_EXPORT_OPTIONS:-rw,fsid=0,async,no_subtree_check,no_root_squash,insecure}"
STATE_DIR=/var/lib/nfs

log() {
    echo "[kda-nfs] $*"
}

if ! grep -qw nfsd /proc/filesystems; then
    log "nfsd module is not loaded, trying modprobe"
    modprobe nfsd || true
fi
if ! grep -qw nfsd /proc/filesystems; then
    log "kernel nfsd is not available on this node (load the nfsd module on the node)"
    exit 1
fi

if ! mountpoint -q /proc/fs/nfsd; then
    mount -t nfsd nfsd /proc/fs/nfsd
fi

# 상태 폴더는 데이터 볼륨에 두어 서버 파드가 다시 떠도 NFSv4 클라이언트 기록(v4recovery)이
# 남게 한다. 그래야 재시작 뒤 클라이언트가 열린 파일을 되찾을 수 있다.
mkdir -p "${STATE_DIR}/v4recovery" "${STATE_DIR}/rpc_pipefs"
touch "${STATE_DIR}/etab" "${STATE_DIR}/rmtab"

# 값을 주면 쓰고, 비우면 커널 기본값(90 초)을 쓴다. nfsd 를 띄우기 전에만 바꿀 수 있다.
if [ -n "${NFSD_LEASE_SECONDS:-}" ]; then
    echo "${NFSD_LEASE_SECONDS}" > /proc/fs/nfsd/nfsv4leasetime
fi
if [ -n "${NFSD_GRACE_SECONDS:-}" ]; then
    echo "${NFSD_GRACE_SECONDS}" > /proc/fs/nfsd/nfsv4gracetime
fi

mkdir -p "${EXPORT_ROOT}"
echo "${EXPORT_ROOT} *(${EXPORT_OPTIONS})" > /etc/exports
exportfs -ra
exportfs -v

MOUNTD_PID=""

stop() {
    log "stopping"
    rpc.nfsd 0 || true
    exportfs -ua || true
    if [ -n "${MOUNTD_PID}" ]; then
        kill "${MOUNTD_PID}" 2>/dev/null || true
    fi
    exit 0
}
trap stop TERM INT

# NFSv4 만(v2, v3 끔). v4 만 쓰면 rpcbind 등록과 lockd 가 필요 없다.
rpc.nfsd -N 2 -N 3 "${THREADS}"
log "nfsd started: threads=${THREADS} export=${EXPORT_ROOT} options=${EXPORT_OPTIONS}"
cat /proc/fs/nfsd/versions || true

# mountd 는 v4 에서도 커널의 내보내기 확인 요청에 답한다. 전면 실행을 뒤에 두고 기다린다.
rpc.mountd -N 2 -N 3 -F &
MOUNTD_PID=$!

# trap 이 바로 돌도록 wait 로 기다린다(sleep 중에는 신호가 미뤄진다).
while kill -0 "${MOUNTD_PID}" 2>/dev/null; do
    wait "${MOUNTD_PID}" || true
done
log "mountd exited"
rpc.nfsd 0 || true
exit 1
