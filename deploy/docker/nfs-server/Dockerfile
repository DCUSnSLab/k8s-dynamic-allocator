# path : /k8s-dynamic-allocator
# docker build -f deploy/docker/nfs-server/Dockerfile -t harbor.cu.ac.kr/k8s_dynamic_allocator/nfs_server:{tag} .
#
# 사용자 PVC(StorageClass kda-nfs)를 담는 NFS 서버. 커널 nfsd 를 쓰므로 파드는 privileged 이고
# 노드에 nfsd 모듈이 필요하다(없으면 시작 스크립트가 노드의 /lib/modules 로 올린다).
# 내보내기는 NFSv4 만 쓴다. rpcbind, lockd 가 필요 없다.
# 데이터 디스크는 XFS 로 만들고, 사용자 폴더마다 PVC 크기로 폴더별 한도를 건다(xfsprogs, quota.py).

FROM ubuntu:20.04

ENV DEBIAN_FRONTEND=noninteractive

RUN apt-get update && apt-get install -y \
    nfs-kernel-server \
    kmod \
    tini \
    xfsprogs \
    python3 \
    && rm -rf /var/lib/apt/lists/*

COPY deploy/docker/nfs-server/start.sh /usr/local/bin/kda-nfs-start
COPY deploy/docker/nfs-server/quota.py /usr/local/bin/kda-nfs-quota
RUN chmod 755 /usr/local/bin/kda-nfs-start /usr/local/bin/kda-nfs-quota

EXPOSE 2049

ENTRYPOINT ["/usr/bin/tini", "--"]
CMD ["/usr/local/bin/kda-nfs-start"]
