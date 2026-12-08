# path : /k8s-dynamic-allocator
# docker build -f deploy/docker/compute/Dockerfile -t harbor.cu.ac.kr/k8s_dynamic_allocator/compute_pod:{tag} .
# docker push harbor.cu.ac.kr/k8s_dynamic_allocator/compute_pod:{tag}

FROM ubuntu:20.04

WORKDIR /app

ENV DEBIAN_FRONTEND=noninteractive

# 시스템 패키지 설치
RUN apt-get update && apt-get install -y \
    python3 \
    python3-pip \
    sshfs \
    fuse \
    nfs-common \
    tini \
    curl \
    vim \
    iputils-ping \
    net-tools \
    sudo \
    && rm -rf /var/lib/apt/lists/*

# fuse.conf 설정 (user_allow_other)
RUN echo "user_allow_other" >> /etc/fuse.conf

# Python 의존성 설치
COPY compute_agent/requirements.txt .
RUN pip3 install --no-cache-dir --upgrade pip && \
    pip3 install --no-cache-dir -r requirements.txt

# Agent 코드 복사
COPY compute_agent/ .
COPY kda_config.py .

# 마운트 포인트 생성(/mnt/nfs 는 NFS 방식에서 사용자 PVC 폴더를 붙이는 자리)
RUN mkdir -p /mnt/chroot /mnt/nfs /root/.ssh

# Agent 포트 노출
EXPOSE 8080
EXPOSE 8081

# tini runs as PID 1 so orphaned sshfs/ssh children are reaped.
ENTRYPOINT ["/usr/bin/tini", "--"]

# Agent 서버 실행
CMD ["python3", "agent.py", "--config-file", "kda_config.py"]
