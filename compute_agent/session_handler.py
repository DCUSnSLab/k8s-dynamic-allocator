"""
Session Handler

- Controller 중계 없이 User(WebTTY) 클라이언트 간 다이렉트 TCP 소켓 연결 서버
- PTY 모듈을 이용한 양방향 Raw 바이너리 TTY/Shell 에뮬레이션 전담
"""

import asyncio
import logging
import os
import pty
import socket
import subprocess
import select
import termios
import struct
import fcntl
import json
import threading
import time
from datetime import datetime
from typing import Dict, List, Optional

from workspace_connector import WorkspaceConnector, session_umount_budget_seconds

logger = logging.getLogger(__name__)

# Last bytes of a session: the command's exit status, so the client can tell a
# finished command from a connection that dropped. Both look like a closed
# socket otherwise. NUL never appears in terminal output from these workloads,
# which keeps the marker from colliding with the stream it rides on.
EXIT_TRAILER_PREFIX = b"\x00KDA_EXIT:"


TCP_KEEPIDLE = int(os.getenv("TCP_KEEPIDLE", "10"))
TCP_KEEPINTVL = int(os.getenv("TCP_KEEPINTVL", "5"))
TCP_KEEPCNT = int(os.getenv("TCP_KEEPCNT", "3"))


class SessionHandler:
    """
    TCP 기반 터미널 서버

    - User와 TCP로 직접 연결
    - PTY를 통한 터미널 에뮬레이션
    - 실시간 입출력 전달, 터미널 설정 동기화
    - 동시 접속 지원 (세션별 로컬 변수 관리)
    """

    IDLE_WATCH_INTERVAL_SECONDS = 10
    REJECT_HEADER_TIMEOUT_SECONDS = 2

    def __init__(self, port: Optional[int] = None) -> None:
        self.port = port or int(os.getenv("COMPUTE_AGENT_TCP_PORT", "8081"))
        self.server: Optional[asyncio.Server] = None
        self._active_sessions: Dict[int, Dict] = {}
        self._skip_release_notify = False
        self._release_notify_debounce_seconds = float(
            os.getenv("COMPUTE_AGENT_RELEASE_NOTIFY_DEBOUNCE_SECONDS", "10")
        )
        self._idle_release_seconds = float(
            os.getenv("COMPUTE_AGENT_IDLE_RELEASE_SECONDS", "60")
        )
        self._idle_since: Optional[float] = None
        self._idle_release_logged = False
        self._idle_watch_task: Optional[asyncio.Task] = None
        self._release_notify_lock = asyncio.Lock()
        self._release_notify_pending = False
        self._release_notify_sent = False
        self._release_notify_task: Optional[asyncio.Task] = None
        self._release_notify_generation = 0
        self._release_notify_cancelled = threading.Event()
        self._release_notify_http_connection_lock = threading.Lock()
        self._release_notify_http_connection = None
        self._controller_release_host = os.getenv("CONTROLLER_RELEASE_HOST", "controller-service")
        self._controller_release_port = int(os.getenv("CONTROLLER_RELEASE_PORT", "9001"))
        self._controller_release_path = os.getenv("CONTROLLER_RELEASE_PATH", "/api/compute/release/")
        self._controller_release_timeout_seconds = float(os.getenv("CONTROLLER_RELEASE_TIMEOUT_SECONDS", "10"))
        self._user_pod_ip = ""
        self._user_pod = ""
        self._ticket_id = ""
        self._mount_context_lock = threading.Lock()
        # NFS 방식: 세션마다 붙잡은 mount namespace(세션 번호 -> 파일 번호, 떼기 끝 신호). 세션이 끝나면 직접 떼고 지운다.
        self._held_namespaces: Dict[int, Dict] = {}

    async def start(self) -> None:
        """TCP 서버 시작"""
        self.server = await asyncio.start_server(
            self.handle_connection,
            host='0.0.0.0',
            port=self.port
        )
        # 서버 소켓에 TCP Keepalive 적용
        for sock in self.server.sockets:
            self._configure_keepalive(sock)
        if self._idle_release_seconds > 0 and self._idle_watch_task is None:
            self._idle_watch_task = asyncio.create_task(self._idle_watch_loop())
        logger.info("Session Handler started on port %s", self.port)

    async def _idle_watch_loop(self) -> None:
        """배정된 채로 세션이 붙지 않는 Compute Pod를 스스로 반납 요청한다.

        세션이 한 번도 없었으면 세션 종료 경로가 돌지 않아 통보 자체가 나가지
        않고, 통보가 실패한 경우에도 다시 시도할 계기가 없다. 두 경우 모두
        User Pod와 Agent가 멀쩡해서 Controller의 정리 조건에도 걸리지 않는다.
        주기는 감지 지연에만 영향을 주므로 판정 기준인 idle_release_seconds와
        달리 고정값을 쓴다.
        """
        while True:
            try:
                await asyncio.sleep(self.IDLE_WATCH_INTERVAL_SECONDS)
                if not self._idle_release_elapsed():
                    continue
                if not self._idle_release_logged:
                    # 재시도까지 매번 남기면 중복이다. 실패는 _notify_release 가 기록한다.
                    self._idle_release_logged = True
                    logger.warning(
                        "[Warning] operation=idle_release_notify idle_seconds=%.0f",
                        self._idle_seconds() or 0.0,
                    )
                await self._notify_release_if_idle()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.warning("[Warning] operation=idle_watch reason=%r", str(exc))

    def _idle_seconds(self) -> Optional[float]:
        """세션 없는 상태가 이어진 시간 (사용 중이거나 미배정이면 None)."""
        if self._active_sessions or self._skip_release_notify:
            return None
        idle_since = self._idle_since
        if idle_since is None:
            return None
        if not self._mount_context_snapshot()["user_pod_ip"]:
            return None
        return time.monotonic() - idle_since

    def _mark_idle_since_now(self) -> None:
        """세션이 없는 상태가 시작된 시각을 갱신한다 (배정 직후, 마지막 세션 종료 시)."""
        self._idle_since = time.monotonic()
        self._idle_release_logged = False

    def _idle_release_elapsed(self) -> bool:
        idle_seconds = self._idle_seconds()
        return idle_seconds is not None and idle_seconds >= self._idle_release_seconds

    async def stop(self) -> None:
        """TCP 서버 중지 — 모든 활성 세션 정리"""
        if self._idle_watch_task and not self._idle_watch_task.done():
            self._idle_watch_task.cancel()
        self._idle_watch_task = None
        for sid, info in list(self._active_sessions.items()):
            process = info.get("process")
            if process and process.poll() is None:
                process.terminate()
                logger.info("Terminated process for session %s", sid)
        self._active_sessions.clear()

        if self.server:
            self.server.close()
            await self.server.wait_closed()
            logger.info("Session Handler stopped")

    async def terminate_all_sessions(self) -> None:
        """외부 요청에 의한 모든 활성 세션/프로세스 강제 종료 (fallback 상태는 변경하지 않음)"""
        count = 0
        for sid, info in list(self._active_sessions.items()):
            process = info.get("process")
            if process and process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=3)
                except subprocess.TimeoutExpired:
                    process.kill()
                count += 1
        if count:
            logger.info("Terminated %d active session(s) by external request", count)

    async def suppress_fallback_release(self) -> None:
        """primary cleanup 성공 후 호출 — fallback release를 확정적으로 억제한다."""
        self._skip_release_notify = True
        self._release_notify_cancelled.set()
        self._clear_mount_context()

        loop = asyncio.get_running_loop()
        await loop.run_in_executor(None, self._close_release_notify_http_connection_sync)

        async with self._release_notify_lock:
            self._release_notify_generation += 1
            self._release_notify_pending = False
            self._release_notify_sent = True
            if self._release_notify_task and not self._release_notify_task.done():
                self._release_notify_task.cancel()

    def _close_release_notify_http_connection_sync(self) -> None:
        with self._release_notify_http_connection_lock:
            release_notify_http_connection = self._release_notify_http_connection
            self._release_notify_http_connection = None
        if release_notify_http_connection:
            try:
                release_notify_http_connection.close()
            except Exception:
                pass

    async def begin_session_lifecycle(self, user_pod_ip: str = "", user_pod: str = "", ticket_id: str = "") -> None:
        with self._mount_context_lock:
            self._user_pod_ip = user_pod_ip or ""
            self._user_pod = user_pod or ""
            self._ticket_id = ticket_id or ""

        self._mark_idle_since_now()
        self._release_notify_cancelled.clear()
        async with self._release_notify_lock:
            self._skip_release_notify = False
            self._release_notify_generation += 1
            self._release_notify_pending = False
            self._release_notify_sent = False
            if self._release_notify_task and not self._release_notify_task.done():
                self._release_notify_task.cancel()
            self._release_notify_task = None

    def _mount_context_snapshot(self) -> Dict[str, str]:
        with self._mount_context_lock:
            return {
                "user_pod_ip": self._user_pod_ip,
                "user_pod": self._user_pod,
                "ticket_id": self._ticket_id,
            }

    def _is_current_mount_context(self, mount_context: Dict[str, str]) -> bool:
        """mount_context 를 잡은 배정이 아직 이어지는지 (반납이나 다음 배정이 없었는지)."""
        return self._mount_context_snapshot() == mount_context

    def _clear_mount_context(self) -> None:
        self._idle_since = None
        self._idle_release_logged = False
        with self._mount_context_lock:
            self._user_pod_ip = ""
            self._user_pod = ""
            self._ticket_id = ""

    def revoke_mount_context(self) -> None:
        """지금 배정을 끝내고 이후 들어오는 세션을 거절한다.

        세션은 시작 전에 mount context 를 확인하므로, 정리에 앞서 이걸 비워
        두면 나가는 사용자의 늦은 연결이 다음 사용자에게 넘길 Pod 에서
        세션을 열지 못한다.
        """
        self._clear_mount_context()

    @staticmethod
    def _configure_keepalive(sock: socket.socket) -> None:
        """TCP Keepalive 설정 — 비정상 연결 끊김 감지용"""
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)
        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_KEEPIDLE, TCP_KEEPIDLE)
        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_KEEPINTVL, TCP_KEEPINTVL)
        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_KEEPCNT, TCP_KEEPCNT)

    def get_sessions(self) -> List[Dict]:
        return [
            {
                "id": sid,
                "addr": str(info["addr"]),
                "command": info.get("command", ""),
                "started_at": info["started_at"].isoformat(),
            }
            for sid, info in self._active_sessions.items()
        ]

    async def handle_connection(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter):
        """
        [신규 터미널 소켓 세션 수립 프로세스]

        - 통신 프로토콜:
          1. Connection 최초 수신: JSON 속성 메타데이터 Header ({command, cwd, rows, cols, term, settings})
          2. 이후 스트림: 터미널 양방향 Raw 바이너리 입출력

        - 세션 독립성: Window Size 제어(io_ctl), 환경변수, pty fd 등 모든 상태는 독립 변수 격리로 처리
        """
        addr = writer.get_extra_info('peername')
        session_id = id(writer)
        client_ip = addr[0]
        connection_started = time.perf_counter()
        ready_at = None
        mount_context = self._mount_context_snapshot()
        mount_user_pod_ip = mount_context.get("user_pod_ip") or client_ip
        # nfs 방식은 사용자 파드 이름으로 PVC 경로를 정한다. 비어 있으면 대신할 값이 없으므로
        # 마운트 단계에서 오류로 끝난다(sshfs 의 client_ip 대체와 다르다).
        mount_user_pod = mount_context.get("user_pod") or ""

        logger.info("[ConnectionOpened] client_ip=%s", client_ip)

        # 재사용하면 Pod 가 다음 사용자에게 넘어가므로, 배정된 User Pod 가 아닌
        # 연결(이전 사용자의 늦은 연결, 배정이 없는 상태의 연결)에는 셸을 주지 않는다
        expected_ip = mount_context.get("user_pod_ip")
        if client_ip != expected_ip:
            logger.warning("[ConnectionRejected] client_ip=%s expected=%s", client_ip, expected_ip or "-")
            await self._reject_connection(reader, writer)
            return

        # 클라이언트 소켓에 TCP Keepalive 적용
        client_sock = writer.get_extra_info('socket')
        if client_sock:
            self._configure_keepalive(client_sock)

        # 세션별 로컬 변수
        process = None
        master_fd = None
        verase_byte = b'\x7f'

        try:
            # 1. 헤더 수신 (JSON)
            line = await reader.readline()
            if not line:
                logger.warning("No data received, closing connection")
                return

            try:
                # JSON 파싱 시도 (새 프로토콜)
                header = json.loads(line.decode('utf-8').strip())
                command = header.get('command')
                cwd = header.get('cwd', '/home/dcuuser')
                rows = header.get('rows', 24)
                cols = header.get('cols', 80)
                term_env = header.get('term', 'xterm-256color')
                settings = header.get('settings', {})
            except json.JSONDecodeError:
                # 하위 호환성 (구 프로토콜: 단순 명령어)
                command = line.decode('utf-8').strip()
                cwd = '/home/dcuuser'
                rows, cols = 24, 80
                term_env = 'xterm-256color'
                settings = {}
                logger.warning("Received legacy command format")

            # 헤더를 기다리는 사이 반납·정리·다음 배정이 일어났으면 이 세션의
            # 작업 공간이 아니다. 여기서 세션 등록까지는 await 가 없어 빈틈이 없다.
            if not self._is_current_mount_context(mount_context):
                logger.warning(
                    "[ConnectionRejected] client_ip=%s expected=%s",
                    client_ip,
                    self._mount_context_snapshot()["user_pod_ip"] or "-",
                )
                return

            # 2. PTY 생성 및 프로세스 시작
            master_fd, slave_fd = pty.openpty()

            # 윈도우 크기 설정
            try:
                fcntl.ioctl(master_fd, termios.TIOCSWINSZ, struct.pack("HHHH", rows, cols, 0, 0))
            except Exception as e:
                logger.warning("Failed to set window size: %s", e)

            # PTY 설정
            try:
                attrs = termios.tcgetattr(slave_fd)
                attrs[3] = attrs[3] | termios.ICANON | termios.ECHO | termios.ECHOE | termios.ECHOK | termios.ISIG
                # 입력 처리
                attrs[0] = attrs[0] | termios.ICRNL
                # 출력 처리
                attrs[1] = attrs[1] | termios.OPOST | termios.ONLCR

                # IUTF8: UTF-8 환경에서 멀티바이트 문자 삭제 지원
                if hasattr(termios, 'IUTF8'):
                    attrs[0] = attrs[0] | termios.IUTF8

                # 특수 문자 설정 negotiation
                cc = attrs[6]

                # 클라이언트에서 VERASE 보냈으면 적용, 아니면 DEL(\x7f) 기본값
                verase = settings.get('verase')
                if verase is not None:
                    cc[termios.VERASE] = bytes([verase])
                    verase_byte = bytes([verase])
                else:
                    cc[termios.VERASE] = b'\x7f'
                    verase_byte = b'\x7f'

                cc[termios.VINTR] = b'\x03'
                cc[termios.VEOF] = b'\x04'

                termios.tcsetattr(slave_fd, termios.TCSANOW, attrs)
            except Exception as e:
                logger.warning("Failed to configure PTY: %s", e)

            if command.endswith("bash") or command.endswith("sh"):
                final_command = [command, "-l"]
            else:
                final_command = ["/bin/bash", "-l", "-c", command]

            env = {**os.environ, "TERM": term_env, "HOME": "/home/dcuuser", "USER": "dcuuser", "RUN_SESSION": "1"}

            def preexec():
                # 1. New Session (setsid)
                os.setsid()
                
                # 2. Controlling Terminal 설정
                try:
                    fcntl.ioctl(0, termios.TIOCSCTTY, 0)
                except Exception:
                    pass

                # 3. Mount Namespace & Chroot 환경 구성
                # unshare -> mount -> chroot -> chdir 수행
                WorkspaceConnector.setup_chroot_namespace(mount_user_pod_ip, cwd=cwd, user_pod=mount_user_pod)

            mount_setup_started = time.perf_counter()
            process = subprocess.Popen(
                final_command,
                stdin=slave_fd,
                stdout=slave_fd,
                stderr=slave_fd,
                shell=False,
                preexec_fn=preexec,
                env=env
            )
            ready_at = time.perf_counter()
            mount_setup_ms = int((ready_at - mount_setup_started) * 1000)
            connect_to_ready_ms = int((ready_at - connection_started) * 1000)
            os.close(slave_fd)

            # 세션이 끝나도 마운트가 커널 뒤 정리로 넘어가지 않게 namespace 를 붙잡는다(NFS 방식만).
            try:
                ns_fd = WorkspaceConnector.hold_session_namespace(process.pid)
            except Exception as exc:
                ns_fd = None
                logger.warning("[Warning] operation=hold_mount_namespace reason=%r", str(exc))
            if ns_fd is not None:
                self._held_namespaces[session_id] = {"fd": ns_fd, "done": asyncio.Event()}

            # 세션 추적 등록
            self._active_sessions[session_id] = {
                "process": process,
                "addr": addr,
                "command": command,
                "started_at": datetime.now(),
                "ready_at": ready_at,
            }
            logger.info(
                "[SessionReady] connect_to_ready_ms=%s mount_setup_ms=%s",
                connect_to_ready_ms,
                mount_setup_ms,
            )

            # 3. 비동기 I/O 처리
            await self._handle_io(reader, writer, master_fd, process, verase_byte)

        except Exception as e:
            logger.error("Connection error: %s", e)
        finally:
            # 정리: master_fd 닫기
            if master_fd is not None:
                try:
                    os.close(master_fd)
                except OSError:
                    pass

            # 프로세스 강제 종료
            if process and process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=3)
                except subprocess.TimeoutExpired:
                    process.kill()
                    logger.warning("Force killed process for session %s", session_id)

            # 세션 추적 제거
            session_info = self._active_sessions.pop(session_id, None)
            # 배정이 끝난 뒤 닫힌 세션이 다음 사용자의 유휴 시계를 건드리면 안 된다
            if not self._active_sessions and self._is_current_mount_context(mount_context):
                self._mark_idle_since_now()

            await self._send_exit_trailer(writer, process)
            writer.close()
            await writer.wait_closed()
            session_ready_at = session_info.get("ready_at") if session_info else None
            session_started_at = session_ready_at or ready_at or connection_started
            session_ms = int((time.perf_counter() - session_started_at) * 1000)
            logger.info("[ConnectionClosed] session_ms=%s", max(0, session_ms))

            # 결과를 보낸 뒤(사용자가 보는 시간에 안 들어감), 반납 전에 이 세션의 NFS 를 뗀다.
            await self._release_session_namespace(session_id)

            # 활성 세션이 없으면 Controller에 자원 해제 요청
            # 위 await 사이에 다음 배정이 시작됐으면, 그 배정을 반납시키지 않도록 건너뛴다
            if self._is_current_mount_context(mount_context):
                await self._notify_release_if_idle()

    async def _release_session_namespace(self, session_id: int) -> None:
        held = self._held_namespaces.get(session_id)
        if not held:
            return
        started = time.perf_counter()
        try:
            loop = asyncio.get_running_loop()
            result = await loop.run_in_executor(None, WorkspaceConnector.release_session_namespace, held["fd"])
            unmount_ms = int((time.perf_counter() - started) * 1000)
            if result["status"] == "ok":
                logger.info(
                    "[SessionUnmounted] status=ok unmount_ms=%s killed=%s", unmount_ms, result["killed"]
                )
            else:
                logger.warning(
                    "[Warning] operation=session_unmount status=%s unmount_ms=%s killed=%s",
                    result["status"],
                    unmount_ms,
                    result["killed"],
                )
        except Exception as exc:
            logger.warning("[Warning] operation=session_unmount reason=%r", str(exc))
        finally:
            self._held_namespaces.pop(session_id, None)
            held["done"].set()

    async def wait_session_unmounts(self) -> None:
        """붙잡은 세션 namespace 가 모두 떼어질 때까지 기다린다(반납 경로에서 파드를 지우기 전).

        세션 처리 끝부분이 떼기를 하므로, 아직 그 차례가 오지 않은 세션까지 포함해 기다린다.
        모든 단계가 시간을 다 쓰는 경우보다 조금 길게 기다리고, 넘기면 경고를 남기고 넘어간다.
        """
        pending = [held["done"] for held in list(self._held_namespaces.values())]
        if not pending:
            return
        budget = session_umount_budget_seconds() + 3.0
        try:
            await asyncio.wait_for(asyncio.gather(*(event.wait() for event in pending)), budget)
        except asyncio.TimeoutError:
            logger.warning(
                "[Warning] operation=wait_session_unmount pending=%s budget_s=%.1f",
                len(self._held_namespaces),
                budget,
            )

    async def _notify_release_if_idle(self):
        """Tell the controller the pod is free, once the last session is gone.

        Fallback path: the primary cleanup suppresses it. Scheduled at most once
        per compute lifecycle, and only while no session is left running.
        """
        # Fast path: avoid lock if obviously not needed (optimization)
        if self._skip_release_notify or self._active_sessions:
            return

        # Double-check with lock to prevent race conditions
        async with self._release_notify_lock:
            if self._skip_release_notify or self._active_sessions:
                return
            # Ensure we only schedule one notification per lifecycle
            if self._release_notify_pending or self._release_notify_sent:
                return
            self._release_notify_pending = True
            loop = asyncio.get_running_loop()
            generation = self._release_notify_generation
            # 컨트롤러가 어느 배정에 대한 반납인지 가릴 수 있게 지금 배정의 티켓을 싣는다
            ticket_id = self._mount_context_snapshot()["ticket_id"]
            self._release_notify_task = loop.create_task(self._notify_release(generation, ticket_id))

    async def _notify_release(self, generation: int, ticket_id: str = ""):
        """
        Controller에 Compute 해제 요청 (TCP 끊김 시 안전망).

        debounce → generation 검증 → cancelled_event 검사 → HTTP 전송 순서로 진행.
        primary cleanup이 먼저 끝나면 cancelled_event.set()와 HTTP 연결 종료로
        fallback 요청을 best-effort로 중단하며, 중복 전송 가능성은 크게 줄이되
        blocking HTTP 자체의 마지막 미세 race window까지 완전히 없애지는 않는다.
        """
        hostname = os.environ.get("HOSTNAME", "")
        if not hostname:
            return

        notified = False
        cancelled_event = self._release_notify_cancelled

        http_connection_lock = self._release_notify_http_connection_lock
        release_host = self._controller_release_host
        release_port = self._controller_release_port
        release_path = self._controller_release_path
        release_timeout = self._controller_release_timeout_seconds

        def make_request():
            if cancelled_event.is_set():
                return False
            import http.client
            payload = {
                "compute_pod": hostname,
                "source": "compute_fallback",
            }
            if ticket_id:
                payload["ticket_id"] = ticket_id
            body = json.dumps(payload).encode("utf-8")
            release_notify_http_connection = None
            try:
                release_notify_http_connection = http.client.HTTPConnection(
                    release_host,
                    release_port,
                    timeout=release_timeout,
                )
                with http_connection_lock:
                    if cancelled_event.is_set():
                        return False
                    self._release_notify_http_connection = release_notify_http_connection
                release_notify_http_connection.connect()
                if cancelled_event.is_set():
                    return False
                # 컨트롤러가 이 파드를 지우므로 응답 뒤 연결을 유지하지 않는다
                release_notify_http_connection.request("POST", release_path, body=body, headers={
                    "Content-Type": "application/json",
                    "Content-Length": str(len(body)),
                    "Connection": "close",
                })
                if cancelled_event.is_set():
                    return False
                response = release_notify_http_connection.getresponse()
                response.read()
                logger.debug("Fallback release notified to Controller (%s)", response.status)
                return True
            except Exception as e:
                if not cancelled_event.is_set():
                    logger.warning("Fallback release notification failed: %s", e)
                return False
            finally:
                with http_connection_lock:
                    if self._release_notify_http_connection is release_notify_http_connection:
                        self._release_notify_http_connection = None
                if release_notify_http_connection:
                    release_notify_http_connection.close()

        loop = asyncio.get_running_loop()
        try:
            await asyncio.sleep(self._release_notify_debounce_seconds)
            async with self._release_notify_lock:
                if generation != self._release_notify_generation:
                    return
                if self._skip_release_notify or self._active_sessions:
                    return
            notified = bool(await loop.run_in_executor(None, make_request))
        except asyncio.CancelledError:
            raise
        finally:
            async with self._release_notify_lock:
                if generation == self._release_notify_generation:
                    self._release_notify_pending = False
                    if notified:
                        self._release_notify_sent = True
                    if self._release_notify_task is asyncio.current_task():
                        self._release_notify_task = None

    async def _send_exit_trailer(self, writer, process) -> None:
        """Tell the client how the command ended, before the socket closes.

        Without this the client cannot distinguish a command that finished
        from a Compute Pod that died mid-command: both arrive as EOF. It used
        to assume success, so a killed Pod was recorded as a successful run,
        and a command that exited non-zero was recorded the same way.
        """
        code = process.returncode if process is not None else None
        if code is None:
            # Reaped without a status, or no process at all. Report it as a
            # failure rather than inventing a zero.
            code = 1
        try:
            writer.write(EXIT_TRAILER_PREFIX + str(int(code)).encode("ascii") + b"\n")
            await writer.drain()
        except (ConnectionResetError, BrokenPipeError, OSError) as exc:
            # The client is already gone; it will see the missing trailer and
            # treat the session as cut, which is the right answer here.
            logger.warning("[Warning] operation=exit_trailer reason=%r", str(exc))

    async def _reject_connection(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        """거절한 연결에 실패 종료 코드를 보내고 닫는다.

        세션 정리 경로(유휴 시계, 반납 요청)는 거치지 않는다. 거절된 연결은
        지금 배정의 세션이 아니기 때문이다.
        """
        try:
            # 헤더를 읽지 않은 채 닫으면 커널이 RST 를 보내 트레일러가 유실될 수 있다
            await asyncio.wait_for(reader.readline(), timeout=self.REJECT_HEADER_TIMEOUT_SECONDS)
        except (asyncio.TimeoutError, OSError, ValueError):
            pass
        await self._send_exit_trailer(writer, None)
        writer.close()
        try:
            await writer.wait_closed()
        except OSError:
            pass

    async def _handle_io(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
        master_fd: int,
        process: subprocess.Popen,
        verase_byte: bytes,
    ):
        """PTY와 TCP 간 I/O 처리 — 세션별 파라미터로 격리"""

        # PTY를 non-blocking으로 설정
        flags = fcntl.fcntl(master_fd, fcntl.F_GETFL)
        fcntl.fcntl(master_fd, fcntl.F_SETFL, flags | os.O_NONBLOCK)

        process_done = asyncio.Event()

        async def read_pty():
            """PTY에서 읽어서 TCP로 전송"""
            while process and process.poll() is None:
                try:
                    readable, _, _ = select.select([master_fd], [], [], 0.01)
                    if readable:
                        data = os.read(master_fd, 4096)
                        if data:
                            writer.write(data)
                            await writer.drain()
                except (ConnectionResetError, BrokenPipeError):
                    break
                except (OSError, BlockingIOError):
                    pass
                await asyncio.sleep(0.01)

            # 프로세스 종료 후 남은 출력 읽기
            for _ in range(10):
                try:
                    readable, _, _ = select.select([master_fd], [], [], 0.05)
                    if readable:
                        data = os.read(master_fd, 4096)
                        if data:
                            writer.write(data)
                            await writer.drain()
                        else:
                            break
                    else:
                        break
                except (OSError, BlockingIOError):
                    break

            # 프로세스 종료 신호
            process_done.set()

        async def read_tcp():
            """TCP에서 읽어서 PTY로 전송 (Raw 바이트)"""
            while not process_done.is_set():
                try:
                    data = await asyncio.wait_for(reader.read(1024), timeout=0.1)
                    if data:
                        # BS(\x08)와 DEL(\x7f) 모두 PTY의 VERASE 값으로 통일
                        data = data.replace(b'\x08', verase_byte)
                        if verase_byte != b'\x7f':
                            data = data.replace(b'\x7f', verase_byte)
                        os.write(master_fd, data)
                    elif reader.at_eof():
                        if process and process.poll() is None:
                            process.terminate()
                        process_done.set()
                        break
                except asyncio.TimeoutError:
                    pass
                except (OSError, BrokenPipeError):
                    if process and process.poll() is None:
                        process.terminate()
                    process_done.set()
                    break

        # 두 태스크 동시 실행
        await asyncio.gather(
            read_pty(),
            read_tcp(),
            return_exceptions=True
        )


# 전역 인스턴스
session_handler = SessionHandler()
