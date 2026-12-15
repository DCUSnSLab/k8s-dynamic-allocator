"""웜 버퍼의 목표 정책: 동적 R 과 축소 쿨다운. 집행(파드 생성, 삭제)과 떼어 둔다.

  desired   = min(max(R, 요청률 몫, 겹침 몫, 수요), N - 받아 간 요청)
  준비 시간 = 최근 Ready 된 파드의 생성 → Ready 시간 평균(관측값)
  요청률    = 최근 K 건(BUFFER_ARRIVAL_SAMPLES, 기본 20)의 도착 속도
  요청률 몫 = 평균이 (요청률 x 준비 시간) 인 포아송 X 에서 P(X >= r) <= epsilon 인 가장 작은 r
  겹침 몫   = 같은 최근 K 건 각각의 "직전 준비 시간 안에 온 요청 수(자기 포함)" 의
              (1 - epsilon) 분위
  목표      = 쿨다운 창 안의 desired 최댓값
  쿨다운    = 준비 시간 p90

R 은 바닥이다. 사전 준비 파드 하나를 쓰면 대신할 파드가 Ready 가 되기까지 준비 시간이
걸린다. 도착한 요청이 바로 받으려면 "자기 + 직전 준비 시간 안에 먼저 온 요청 수" 만큼
사전 준비 파드가 있어야 한다. 두 몫은 이 수를 다르게 어림한다.
  요청률 몫  도착이 무작위(포아송)라고 보고 평균 속도로 계산한다. 요청이 끊기면 지금
             시각까지의 간격이 길어져 저절로 내려간다.
             요청마다 파드를 하나 새로 만들므로, 어느 순간 만들어지는 중인 파드 수는 평균이
             (요청률 x 준비 시간 평균) 인 포아송 분포를 따른다. 준비 시간이 어떤 분포든 같다.
             요청이 기다리는 것은 사전 준비 파드 r 개가 모두 아직 만들어지는 중일 때뿐이고,
             그러려면 만들어지는 중인 파드가 r 개 이상이어야 한다. 그래서 P(X >= r) 는 바로
             받지 못할 확률의 상한이고, epsilon 은 이 상한이다. 준비 시간이 고르면 실제 대기는
             상한과 같고, 들쭉날쭉하면 그보다 낮다.
             준비 시간은 평균을 쓴다. 느린 쪽(p90)을 쓰면 모든 파드가 느린 쪽만큼 걸린다고 보는
             셈이라 상한 위에 여유가 한 번 더 붙고, 한꺼번에 만들어 느려지면 p90 이 뛰어 더
             만드는 되먹임이 생긴다(12/15 실험 2, epsilon 0.01 에서 목표 42 개, N 에 92 번 막힘).
             준비가 전체로 느려지면 평균도 따라 오른다.
             여러 파드가 함께 느려지는 때, 파드 보충이 늦는 때, 부하가 갑자기 바뀌는 순간은 이
             상한 밖이다.
  겹침 몫    최근 요청에서 실제로 센다. 무작위 가정보다 몰려 오는 도착을 잡는다.
             epsilon 0.05 에서 20건이면 두 번째, 50건이면 세 번째로 큰 값이고, 10건이면 가장 큰 값이다.
보는 건수 K 는 epsilon 과 따로 정한다. epsilon 은 상한만 정하고, K 는 부하 변화를 따라가는
속도와 몰림을 기억하는 길이를 정한다. 짧으면 빨리 따라가지만 몇 건에 크게 흔들린다(10건이면
몰림 10건이 2초 안에 와 요청률이 초당 5건으로 읽히고 목표가 40개를 넘는다). 길면 매끄럽지만
늦게 따라가고, 부하가 내려간 뒤에도 지나간 몰림을 오래 붙잡는다. 실험 2 에서 10, 20, 50 건을
비교한다. 11/30 식은 K 를 1/epsilon 으로 묶어, epsilon 을 바꾸면 이 길이도 같이 바뀌었다.
두 몫 모두 도착이 준비 시간 최소 표본(BUFFER_SCALE_DOWN_COOLDOWN_MIN_SAMPLES, 10)만큼 모이면
계산한다. 그 전(기동 직후)에는 R 과 수요만 쓴다. K 건이 다 차기 전에는 있는 만큼 쓴다.
수요(대기 + 아직 파드를 못 받은 요청)가 더 크면 수요를 따른다.

고정 모드(비교군)는 R 을 그대로 쓴다. 요청률, 겹침, 수요를 보지 않는다.
쿨다운 길이는 설정이 아니라 관측값에서 나온다.

develop 의 BufferCapacityReconciler 에 있던 정책 계산을 그대로 옮겼다. 그쪽은
Deployment 집행(replicas, 게이트, 공급 락)과 한 클래스에 섞여 있었다.
"""

import logging
import math
import threading
import time
from datetime import datetime
from typing import Callable, Dict, List, Optional

from config import settings

logger = logging.getLogger(__name__)


class BufferPolicy:
    # 쿨다운에 쓰는 분위. 높은 쪽이 맞다 - "줄였다가 되돌려지지 않으려면 얼마나
    # 기다려야 하나"의 답이고, 중앙값으로 맞추면 절반은 되돌려진다.
    COOLDOWN_QUANTILE = 0.9

    def __init__(self, queues):
        self.queues = queues
        self.cooldown_samples = max(1, int(settings.BUFFER_SCALE_DOWN_COOLDOWN_SAMPLES))
        self.cooldown_min_samples = max(1, int(settings.BUFFER_SCALE_DOWN_COOLDOWN_MIN_SAMPLES))
        # 요청률과 겹침 몫이 보는 최근 도착 수 K. Redis 는 도착을 ARRIVAL_KEEP(200) 건까지 남긴다.
        self.arrival_samples = max(1, int(getattr(settings, "BUFFER_ARRIVAL_SAMPLES", 20) or 20))
        # 두 몫을 계산하기 시작하는 도착 수. 준비 시간 최소 표본과 같은 수를 쓴다.
        self.min_arrivals = min(self.cooldown_min_samples, self.arrival_samples)
        self._leadership_validator: Callable[[], bool] = lambda: True
        # 비교군별로: 파드 준비 시간 표본, 최근 목표, 쿨다운이 막아낸 축소 횟수.
        # 다른 스레드가 상태를 읽으므로 _churn_lock 으로 보호한다.
        self._churn_lock = threading.Lock()
        self._churn: Dict[str, Dict] = {}

    # ------------------------------------------------------------------ 목표

    @staticmethod
    def desired_detail(
        reserve: int,
        capacity: int,
        settled: int,
        demand: int,
        rate: Optional[int] = None,
        overlap: Optional[int] = None,
        fixed: bool = False,
    ) -> Dict:
        """R, 요청률 몫, 겹침 몫, 수요, 남은 N 자리로 버퍼 목표를 정한다. 무엇이 목표를
        정했는지도 돌려준다.

        settled 는 Ready 파드를 받아 간 요청 수다. demand 는 대기 + 아직 Ready 파드를 못
        받은 요청이다. rate, overlap 이 None 이면 그 몫을 쓰지 않는다(준비 시간 표본이나
        도착 기록이 모자란 기동 직후). fixed 면 R 만 쓴다.
        """
        room = max(0, int(capacity) - int(settled))
        want = int(reserve)
        bound = "reserve"
        if not fixed:
            for name, value in (("rate", rate), ("overlap", overlap), ("demand", demand)):
                if value is not None and int(value) > want:
                    want = int(value)
                    bound = name
        if room < want:
            return {"desired": room, "bound_by": "room"}
        return {"desired": want, "bound_by": bound}

    @staticmethod
    def overlap_counts(times: List[float], lead: float, last: int) -> List[int]:
        """시각순 도착 times 의 마지막 last 건마다, 직전 lead 초 안에 온 도착 수(자기 포함).

        (t - lead, t] 안의 도착을 센다. 마지막 last 건 앞의 도착도 직전 창 안이면 센다
        (그래서 times 는 마지막 last 건보다 길게 넘겨도 된다).
        """
        ordered = sorted(float(t) for t in times)
        window = max(0.0, float(lead))
        out: List[int] = []
        start = max(0, len(ordered) - max(0, int(last)))
        j = 0
        for i, t in enumerate(ordered):
            while j < i and ordered[j] <= t - window:
                j += 1
            if i >= start:
                out.append(i - j + 1)
        return out

    @staticmethod
    def upper_quantile(values: List[int], epsilon: float) -> int:
        """값들의 (1 - epsilon) 분위. 정렬한 값의 ceil((1 - epsilon) n) 번째(1부터 셈).

        20개, epsilon 0.05 면 19 번째, 즉 두 번째로 큰 값이다. 20 건 중 19 건은 이 수의
        사전 준비 파드로 바로 받았다는 뜻이다. 50개면 48 번째(세 번째로 큰 값), 10개면 10 번째
        (가장 큰 값)다. 비어 있으면 0.
        """
        if not values:
            return 0
        ordered = sorted(int(v) for v in values)
        rank = int(math.ceil((1.0 - float(epsilon)) * len(ordered) - 1e-9))
        return ordered[min(len(ordered) - 1, max(0, rank - 1))]

    @staticmethod
    def poisson_reserve(mean_arrivals: float, epsilon: float) -> int:
        """평균이 mean_arrivals 인 포아송 X 에서 P(X >= r) <= epsilon 인 가장 작은 r.

        mean_arrivals 는 요청률 x 준비 시간 평균, 곧 만들어지는 중인 파드 수의 평균이다.
        사전 준비 파드 r 개가 모두 만들어지는 중이려면 X >= r 이어야 하므로 이 확률이 바로
        받지 못할 확률의 상한이다. 확률은 점화식으로 더해 큰 평균에서도 넘치지 않는다.
        """
        m = max(0.0, float(mean_arrivals))
        eps = float(epsilon)
        if m == 0.0:
            return 0
        pmf = math.exp(-m)
        below = 0.0  # P(X < r)
        r = 0
        while 1.0 - below > eps:
            below += pmf
            r += 1
            pmf *= m / r
            if r > 10000:  # 계산 보호. N 이 훨씬 먼저 묶는다.
                break
        return r

    def observed_reserve(
        self,
        compute_type: str,
        arrival_times: List[float],
        now: float,
        epsilon: float,
    ) -> Optional[Dict]:
        """최근 도착 기록과 관측 준비 시간으로 요청률 몫과 겹침 몫을 구한다.

        준비 시간 표본이 모자라면(기동 직후) None 이다. 그때는 R 과 수요만 쓴다.

        두 몫 모두 최근 K(arrival_samples) 건을 본다. 요청률은 그 가운데 가장 오래된 도착부터
        지금까지의 간격으로 잰다((K - 1) / (지금 - 가장 오래된 도착)). 지금 시각을 쓰므로 요청이
        끊기면 요청률이 저절로 내려간다. 겹침 몫은 그 K 건 각각의 겹침 수를 센다. 도착이
        min_arrivals(10) 건 모이기 전에는 두 몫을 쓰지 않는다 - 두 건이 1초 간격으로 오면 초당
        1건으로 읽히는 것처럼, 적은 건수로 잰 값은 크게 흔들린다. K 건이 다 차기 전에는 있는
        만큼 쓴다. 준비 시간은 두 몫 모두 평균이다(쿨다운만 p90).
        """
        lead = self.ready_time_mean(compute_type)
        if lead is None:
            return None
        size = self.arrival_samples
        times = sorted(float(t) for t in arrival_times)
        recent = times[-size:]
        rate_r = None
        rate_per_s = None
        overlap_r = None
        if len(recent) >= self.min_arrivals:
            span = max(1e-6, float(now) - recent[0])
            rate_per_s = (len(recent) - 1) / span
            rate_r = self.poisson_reserve(rate_per_s * lead, epsilon)
            overlap_r = self.upper_quantile(self.overlap_counts(times, lead, size), epsilon)
        return {
            "rate_r": rate_r,
            "overlap_r": overlap_r,
            "arrivals_n": len(recent),
            "rate_per_s": rate_per_s,
            "lead_s": lead,
            "sample_size": size,
        }

    def window_max(self, compute_type: str) -> Optional[int]:
        """쿨다운 창 안에서 본 목표의 최댓값. 아직 본 것이 없으면 None."""
        with self._churn_lock:
            values = [value for _, value in self._churn_state(compute_type)["targets"]]
        return max(values) if values else None

    # ------------------------------------------------------------------ 권한

    def set_leadership_validator(self, validator: Callable[[], bool]) -> None:
        self._leadership_validator = validator

    def _has_write_authority(self) -> bool:
        try:
            return bool(self._leadership_validator())
        except Exception:
            logger.exception("[Failed] operation=leadership_validation")
            return False

    # ------------------------------------------------------------------ 쿨다운

    def _churn_state(self, compute_type: str) -> Dict:
        return self._churn.setdefault(
            compute_type,
            {
                # 파드 생성 → Ready 에 걸린 시간들. 준비 시간(두 몫은 평균, 쿨다운은 p90)을 정한다.
                "creates": [],
                # Ready 이벤트는 한 파드에 여러 번 오므로 센 것을 기억한다.
                "created_seen": [],
                "last_target": None,
                "held_back": 0,
                "cooldown": None,
                # (관측 시각, 그때의 목표). 쿨다운 창 밖으로 나간 것은 버린다.
                "targets": [],
                # 이 프로세스가 이 타입의 목표를 보기 시작한 시각. targets 가 쿨다운
                # 창을 아직 덮지 못했는지 판정한다.
                "observing_since": None,
            },
        )

    def _share_sample(self, compute_type: str, kind: str, value: float) -> None:
        """표본을 컨트롤러 사이에 공유한다. 실패는 무시한다.

        쿨다운 표본이 프로세스 메모리에만 있으면 컨트롤러가 재시작되거나 리더가 바뀔 때
        사라지고, 다시 쌓일 때까지 쿨다운이 0 이 되어 수요 축소가 무조건 통과한다.
        표본 자체는 "이 클러스터에서 파드를 세우는 데 걸리는 시간" 이라 누가 관측했는지와
        무관하므로 공유해도 된다.

        쓰는 것은 리더만 한다. 양쪽이 같은 파드의 Ready 를 보고 각자 넣으면 같은 값이
        두 번 들어가고, 중복 제거는 프로세스별이라 막지 못한다. 읽기는 둘 다 한다.

        실험 시작 때는 reset_server 가 Redis 를 비우므로 표본이 없는 상태로 출발한다.
        그것은 의도된 것이다(매 실행을 같은 조건에서 시작).
        """
        try:
            if not self._has_write_authority():
                return
            self.queues.record_churn_sample(compute_type, kind, float(value), self.cooldown_samples)
        except Exception as exc:
            logger.debug(
                "[BufferChurnSampleSkipped] compute_type=%s kind=%s reason=%r",
                compute_type,
                kind,
                str(exc),
            )

    def _shared_or_local(self, compute_type: str, kind: str, local: List[float]) -> List[float]:
        """공유 표본이 더 많으면 그것을 쓰고, 읽을 수 없으면 메모리 쪽으로 물러선다."""
        try:
            shared = self.queues.churn_samples(compute_type, kind)
        except Exception:
            return local
        return shared if len(shared) >= len(local) else local

    def ready_time_quantile(self, compute_type: str, quantile: float = COOLDOWN_QUANTILE) -> Optional[float]:
        """최근 Ready 된 파드의 생성 → Ready 시간의 분위수(기본 p90). 표본이 모자라면 None.

        사전 준비 파드가 쓰이면 리컨실러는 파드 이벤트로 바로 깨어나 대신할 파드를 만든다.
        그래서 준비 시간은 생성 → Ready 로 본다. 쿨다운에 쓴다 - 높은 분위라야 준비가
        평소보다 늦어지는 때에도 줄였다가 되돌려지지 않는다.
        """
        with self._churn_lock:
            local = list(self._churn_state(compute_type)["creates"])
        creates = sorted(self._shared_or_local(compute_type, "create", local))
        if len(creates) < self.cooldown_min_samples:
            return None
        return float(creates[min(len(creates) - 1, int(len(creates) * quantile))])

    def ready_time_mean(self, compute_type: str) -> Optional[float]:
        """최근 Ready 된 파드의 생성 → Ready 시간 평균. 두 몫의 준비 시간이다. 표본이 모자라면 None.

        표본은 쿨다운과 같은 최근 표본이다. 준비가 느려지면 평균도 따라 올라간다.
        """
        with self._churn_lock:
            local = list(self._churn_state(compute_type)["creates"])
        creates = self._shared_or_local(compute_type, "create", local)
        if len(creates) < self.cooldown_min_samples:
            return None
        return float(sum(creates)) / len(creates)

    def create_time_seconds(self, compute_type: str, quantile: float = COOLDOWN_QUANTILE) -> float:
        """ready_time_quantile 과 같고, 표본이 모자라면 0."""
        value = self.ready_time_quantile(compute_type, quantile)
        return 0.0 if value is None else value

    def cooldown_seconds(self, compute_type: str) -> float:
        """준비 시간(생성 → Ready p90). 설정에 적힌 숫자가 아니다.

        줄였다가 바로 필요해지면 사용자가 파드를 다시 세우는 시간만큼 기다린다. 그보다
        짧게 기다리고 줄일 이유가 없다. 그보다 길게 붙잡는 일은 겹침 몫이 맡는다 - 최근
        K 건에 몰림이 남아 있는 동안 겹침 몫이 목표를 그만큼 유지한다.

        표본이 모자란 때(기동 직후)는 0 을 돌려준다.
        """
        return self.create_time_seconds(compute_type)

    def note_target(self, compute_type: str, desired: int, cooldown: float) -> None:
        """이번 패스의 목표를 적고, 쿨다운 창 밖으로 나간 목표를 버린다."""
        now = time.monotonic()
        target = int(desired)
        cutoff = now - max(0.0, cooldown)
        with self._churn_lock:
            state = self._churn_state(compute_type)
            if state["observing_since"] is None:
                state["observing_since"] = now
            state["last_target"] = target

            targets = state["targets"]
            targets.append((now, target))
            while targets and targets[0][0] < cutoff:
                targets.pop(0)

    def cooldown_blocks_scale_down(self, compute_type: str, target: int, cooldown: float) -> Optional[float]:
        """아직 기다려야 하는 초, 또는 줄여도 될 때 None.

        창 안에서 목표가 지금보다 높았던 적이 있으면 아직 출렁이는 중이므로 기다린다.
        내내 지금 이하였다면 수요가 가라앉은 것이고, 그때의 축소는 되돌려지지 않는다.

        이력이 창을 아직 덮지 못했으면(이 프로세스가 방금 떴거나 리더가 막 바뀜)
        "창 안에 더 높은 목표가 없었다" 를 말할 수 없으므로 기다린다 - 축소를 미루는
        쪽은 파드를 들고 있는 방향이라 되돌릴 수 있다. N 은 이 보류와 무관하게
        지켜진다(만들 때 N 여유 안에서만 만든다).
        """
        if cooldown <= 0:
            return None
        now = time.monotonic()
        with self._churn_lock:
            state = self._churn_state(compute_type)
            state["cooldown"] = cooldown
            observing_since = state["observing_since"]
            if observing_since is not None:
                observed = now - observing_since
                if observed < cooldown:
                    state["held_back"] += 1
                    return cooldown - observed
            higher = [(at, value) for at, value in state["targets"] if value > int(target)]
            if not higher:
                return None
            newest_at = max(at for at, _ in higher)
            state["held_back"] += 1
        remaining = cooldown - (now - newest_at)
        return remaining if remaining > 0 else None

    def note_create_time(self, compute_type: str, uid: str, created: datetime, ready: datetime) -> None:
        """파드가 Ready 가 된 순간, 생성 → Ready 시간을 표본에 넣는다.

        준비 시간(두 몫은 평균, 쿨다운은 p90)이 되는 값이다. Ready 이벤트는 같은 파드에 여러 번 오므로 uid 로
        한 번만 센다. 시각이 없으면 조용히 넘어간다 - 추정기는 표본이 모자라면 스스로
        비켜선다.
        """
        if not uid or created is None or ready is None:
            return
        try:
            seconds = (ready - created).total_seconds()
        except Exception:
            return
        if seconds < 0:
            return
        with self._churn_lock:
            state = self._churn_state(compute_type)
            if uid in state["created_seen"]:
                return
            state["created_seen"].append(uid)
            if len(state["created_seen"]) > self.cooldown_samples * 2:
                del state["created_seen"][: len(state["created_seen"]) - self.cooldown_samples * 2]
            state["creates"].append(seconds)
            if len(state["creates"]) > self.cooldown_samples:
                del state["creates"][: len(state["creates"]) - self.cooldown_samples]
        self._share_sample(compute_type, "create", seconds)

