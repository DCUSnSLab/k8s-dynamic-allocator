#!/bin/sh
# 커널 nfsd 로 EXPORT_ROOT 를 NFSv4 로만 내보낸다.
#
# 사용자 폴더(EXPORT_ROOT/네임스페이스/PVC 이름)는 csi-driver-nfs 가 PVC 를 만들 때 만든다.
# 여기서는 데이터 디스크를 붙이고, 폴더별 한도 관리(kda-nfs-quota)와 nfsd, mountd 를 띄운다.
#
# 데이터 디스크는 블록 장치로 받아 여기서 XFS 로 만들고 폴더별 한도(prjquota)를 켜서 붙인다.
# XFS 의 폴더별 한도는 root(sudo) 쓰기도 막는다(ext4 는 root 가 한도를 넘는다). 한도 기능은 처음
# 붙일 때만 켤 수 있어 쿠버네티스가 붙여 주는 파일 시스템 볼륨 대신 블록 장치를 쓴다.
# 노드 로컬 디스크(폴더)를 받으면 그 안의 큰 파일 하나를 loop 장치로 붙여 블록 장치로 쓴다(NFS_DATA_IMAGE).
set -eu

# 열린 파일 수 한도가 아주 크면(d4 컨테이너 기본값 약 10억, d3 는 1,024) rpc.mountd(libtirpc)가 그 수만큼
# 연결 표를 잡아 시작하자마자 메모리 한도를 넘는다(12/14 d4 에서 OOMKilled). 65536 이면 mountd 가 약 6MB 다.
nofile=$(ulimit -n)
if [ "${nofile}" = unlimited ] || [ "${nofile}" -gt 65536 ]; then
    ulimit -n 65536
fi

EXPORT_ROOT="${NFS_EXPORT_ROOT:-/exports}"
THREADS="${NFSD_THREADS:-8}"
# no_root_squash: 사용자 파드 init 이 root 로 cp -a(소유자 유지)하고, sudo, apt, 연산 쪽 sudo 가
# root 로 쓴다. async: sync 면 작은 파일 만들기가 파일마다 디스크 기록을 기다린다.
EXPORT_OPTIONS="${NFS_EXPORT_OPTIONS:-rw,fsid=0,async,no_subtree_check,no_root_squash,insecure}"
STATE_DIR=/var/lib/nfs
DATA_DEVICE="${NFS_DATA_DEVICE:-/dev/kda-nfs-data}"
DATA_MOUNT="${NFS_DATA_MOUNT:-/srv/kda-nfs}"
DATA_IMAGE="${NFS_DATA_IMAGE:-}"
DATA_IMAGE_SIZE="${NFS_DATA_IMAGE_SIZE:-}"
LOOP_DEVICE=""

log() {
    echo "[kda-nfs] $*"
}

# 로컬 디스크 방식: 노드 파일 시스템은 폴더별 한도를 켜고 붙어 있지 않아(d4 /data 는 noquota) 한도를 걸
# 수 없다. 그래서 그 위의 큰 파일 하나에 우리 XFS 를 만든다. 파일은 sparse 라 쓴 만큼만 자리를 차지한다.
# direct-io 로 붙여 같은 데이터가 노드 메모리 캐시에 두 번(파일, XFS) 올라가지 않게 한다.
attach_image() {
    if [ ! -e "${DATA_IMAGE}" ]; then
        if [ -z "${DATA_IMAGE_SIZE}" ]; then
            log "data image ${DATA_IMAGE} is missing and NFS_DATA_IMAGE_SIZE is not set"
            exit 1
        fi
        truncate -s "${DATA_IMAGE_SIZE}" "${DATA_IMAGE}"
        log "created sparse data image ${DATA_IMAGE} (${DATA_IMAGE_SIZE})"
    elif [ -n "${DATA_IMAGE_SIZE}" ]; then
        # 크기를 키웠으면 파일만 늘린다(줄이지 않는다). 파일 시스템은 붙인 뒤 xfs_growfs 로 늘린다.
        truncate -s ">${DATA_IMAGE_SIZE}" "${DATA_IMAGE}"
    fi
    # 서버가 비정상으로 끝나면 loop 장치가 노드에 남는다. 같은 파일(inode 와 장치 번호)에 붙은 것이 있으면 다시 쓴다.
    image_ino=$(stat -c %i "${DATA_IMAGE}")
    image_dev=$((0x$(stat -c %D "${DATA_IMAGE}")))
    image_majmin="$(( (image_dev >> 8) & 0xfff )):$(( (image_dev & 0xff) | ((image_dev >> 12) & 0xfff00) ))"
    LOOP_DEVICE=$(losetup -n -l -O NAME,BACK-INO,BACK-MAJ:MIN \
        | awk -v ino="${image_ino}" -v mm="${image_majmin}" '$2 == ino && $3 == mm { print $1; exit }')
    if [ -n "${LOOP_DEVICE}" ]; then
        log "reusing ${LOOP_DEVICE} already attached to ${DATA_IMAGE}"
    else
        LOOP_DEVICE=$(losetup -f)
    fi
    # 컨테이너의 /dev 는 시작 때의 장치만 있다. 노드가 새로 만든 loop 장치는 여기서 만든다.
    if [ ! -b "${LOOP_DEVICE}" ]; then
        mknod "${LOOP_DEVICE}" b 7 "${LOOP_DEVICE#/dev/loop}"
    fi
    if ! losetup "${LOOP_DEVICE}" >/dev/null 2>&1; then
        losetup --direct-io=on --sector-size 4096 "${LOOP_DEVICE}" "${DATA_IMAGE}"
        log "attached ${DATA_IMAGE} to ${LOOP_DEVICE} (direct-io, 4KiB sectors)"
    else
        losetup -c "${LOOP_DEVICE}"
    fi
    DATA_DEVICE="${LOOP_DEVICE}"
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

if [ -n "${DATA_IMAGE}" ]; then
    attach_image
fi

# 데이터 디스크: 아무 것도 없을 때만 XFS 로 만든다. 다른 파일 시스템이나 알 수 없는 내용이 있으면
# 지우지 않고 멈춘다.
if [ ! -b "${DATA_DEVICE}" ]; then
    log "data device ${DATA_DEVICE} is not a block device"
    exit 1
fi
set +e
data_fs=$(blkid -p -s TYPE -o value "${DATA_DEVICE}")
probe_status=$?
set -e
if [ "${probe_status}" -eq 2 ]; then
    log "formatting empty ${DATA_DEVICE} as xfs"
    mkfs.xfs -q -L kda-nfs "${DATA_DEVICE}"
    data_fs=xfs
elif [ "${probe_status}" -ne 0 ]; then
    log "cannot probe ${DATA_DEVICE} (blkid exit ${probe_status}), refusing to format"
    exit 1
fi
if [ "${data_fs}" != xfs ]; then
    log "${DATA_DEVICE} holds '${data_fs}', expected xfs, refusing to format"
    exit 1
fi
mkdir -p "${DATA_MOUNT}"
mount -o prjquota "${DATA_DEVICE}" "${DATA_MOUNT}"
if ! xfs_quota -x -c "state -p" "${DATA_MOUNT}" | grep -q "Enforcement: ON"; then
    log "project quota enforcement is off on ${DATA_MOUNT}"
    exit 1
fi
if [ -n "${LOOP_DEVICE}" ]; then
    # 파일을 키웠으면 파일 시스템도 늘린다(그대로면 바뀌는 것 없음).
    xfs_growfs "${DATA_MOUNT}" >/dev/null
fi
mkdir -p "${DATA_MOUNT}/exports" "${DATA_MOUNT}/nfs-state" "${EXPORT_ROOT}" "${STATE_DIR}"
mount --bind "${DATA_MOUNT}/exports" "${EXPORT_ROOT}"
mount --bind "${DATA_MOUNT}/nfs-state" "${STATE_DIR}"
log "data disk ${DATA_DEVICE} mounted on ${DATA_MOUNT} (xfs, prjquota)"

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

# 위임(delegation)을 끈다. 위임을 든 클라이언트는 파일 시스템을 정리할 때 서버에 위임을 돌려줘야 하는데, 그 전에
# 클라이언트 연산 파드가 지워지면 돌려줄 길이 없어 클라이언트 노드 전체 sync 가 멈췄다(12/09 n1, 재부팅으로만 풀림).
# 또 같은 파일을 다른 클라이언트가 열면 위임 회수를 기다려 작업 시간이 흔들렸다. 커널 nfsd 는 위임을 커널 파일
# lease 로 주고 끄는 스위치는 fs.leases-enable 하나다. 이 값은 컨테이너별로 나뉘지 않는 노드 전체 설정이라
# 노드의 다른 lease 사용자(Samba 등)에도 적용된다(12/09 d3 확인: lease 를 쓰는 것은 이 nfsd 뿐). 노드가
# 재부팅되면 1 로 돌아가므로 nfsd 를 띄우기 전에 매번 건다. 걸지 못하면 위임이 켜진 채 뜨지 않게 멈춘다.
LEASES=/proc/sys/fs/leases-enable
leases_before=$(cat "${LEASES}")
if ! echo 0 > "${LEASES}"; then
    log "cannot set fs.leases-enable to 0 (was ${leases_before}), refusing to start with delegations on"
    exit 1
fi
log "fs.leases-enable ${leases_before} -> $(cat "${LEASES}") (NFSv4 delegations off)"

echo "${EXPORT_ROOT} *(${EXPORT_OPTIONS})" > /etc/exports
exportfs -ra
exportfs -v

MOUNTD_PID=""
QUOTA_PID=""

release_data() {
    # nfsd 를 멈추고 내보내기를 비운 뒤 풀어야 블록 장치가 비어 다음 파드가 붙일 수 있다.
    umount "${EXPORT_ROOT}" "${STATE_DIR}" "${DATA_MOUNT}" 2>/dev/null || true
    # loop 장치도 뗀다. 아직 쓰는 곳이 있으면 마지막 사용이 끝날 때 떼어진다(losetup 의 자동 떼기).
    if [ -n "${LOOP_DEVICE}" ]; then
        losetup -d "${LOOP_DEVICE}" 2>/dev/null || true
    fi
}

stop() {
    log "stopping"
    rpc.nfsd 0 || true
    exportfs -ua || true
    exportfs -f || true
    for pid in "${MOUNTD_PID}" "${QUOTA_PID}"; do
        if [ -n "${pid}" ]; then
            kill "${pid}" 2>/dev/null || true
        fi
    done
    release_data
    exit 0
}
trap stop TERM INT

# NFSv4 만(v2, v3 끔). v4 만 쓰면 rpcbind 등록과 lockd 가 필요 없다.
rpc.nfsd -N 2 -N 3 "${THREADS}"
log "nfsd started: threads=${THREADS} export=${EXPORT_ROOT} options=${EXPORT_OPTIONS}"
cat /proc/fs/nfsd/versions || true

# 사용자 폴더마다 PVC 크기로 폴더별 한도를 건다. 멈추면 다시 띄운다.
(
    child=""
    # 멈출 때 자식도 함께 내린다. 남아 있으면 데이터 디스크를 붙잡아 풀리지 않는다.
    trap 'if [ -n "${child}" ]; then kill "${child}" 2>/dev/null; fi; exit 0' TERM
    while :; do
        kda-nfs-quota &
        child=$!
        wait "${child}" || true
        log "kda-nfs-quota exited, restarting in 5s"
        sleep 5
    done
) &
QUOTA_PID=$!

# mountd 는 v4 에서도 커널의 내보내기 확인 요청에 답한다. 전면 실행을 뒤에 두고 기다린다.
rpc.mountd -N 2 -N 3 -F &
MOUNTD_PID=$!

# trap 이 바로 돌도록 wait 로 기다린다(sleep 중에는 신호가 미뤄진다).
while kill -0 "${MOUNTD_PID}" 2>/dev/null; do
    wait "${MOUNTD_PID}" || true
done
log "mountd exited"
rpc.nfsd 0 || true
exportfs -ua || true
if [ -n "${QUOTA_PID}" ]; then
    kill "${QUOTA_PID}" 2>/dev/null || true
fi
release_data
exit 1
