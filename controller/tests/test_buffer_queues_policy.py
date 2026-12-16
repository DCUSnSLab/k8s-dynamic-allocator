"""버퍼 직접 관리가 새로 쓰는 큐 조회와 정책(BufferPolicy) 계산.

큐는 Redis 서버 없이 가짜 클라이언트로, 정책은 모듈만 따로 읽어 확인한다.
"""

import importlib.util
import sys
import time
import types
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

CONTROLLER = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(CONTROLLER / "rest_api"))
QUEUE_DIR = CONTROLLER / "services" / "queue"
PACKAGE_NAME = "direct_queue_test_package"
queue_package = types.ModuleType(PACKAGE_NAME)
queue_package.__path__ = [str(QUEUE_DIR)]
sys.modules[PACKAGE_NAME] = queue_package
_spec = importlib.util.spec_from_file_location(
    f"{PACKAGE_NAME}.compute_queues", QUEUE_DIR / "compute_queues.py"
)
queue_module = importlib.util.module_from_spec(_spec)
sys.modules[_spec.name] = queue_module
_spec.loader.exec_module(queue_module)


def load_policy_class():
    config = types.ModuleType("config")
    config.settings = SimpleNamespace(
        BUFFER_SCALE_DOWN_COOLDOWN_SAMPLES=20,
        BUFFER_SCALE_DOWN_COOLDOWN_MIN_SAMPLES=3,
    )
    spec = importlib.util.spec_from_file_location(
        "buffer_policy_under_test", CONTROLLER / "services" / "compute" / "buffer_policy.py"
    )
    module = importlib.util.module_from_spec(spec)
    with patch.dict(sys.modules, {"config": config}):
        spec.loader.exec_module(module)
    return module.BufferPolicy


BufferPolicy = load_policy_class()


class FakePipeline:
    def __init__(self, client):
        self.client = client
        self.ops = []

    def __enter__(self):
        return self

    def __exit__(self, *_):
        return False

    def hgetall(self, key):
        self.ops.append(("hgetall", key))

    def hmget(self, key, *fields):
        self.ops.append(("hmget", key, fields))

    def hget(self, key, field):
        self.ops.append(("hget", key, field))

    def zadd(self, key, mapping, xx=False):
        self.ops.append(("zadd", key, mapping, xx))

    def zscore(self, key, member):
        self.ops.append(("zscore", key, member))

    def zremrangebyscore(self, key, low, high):
        self.ops.append(("zremrangebyscore", key, high))

    def zrange(self, key, start, end):
        self.ops.append(("zrange", key))

    def execute(self):
        self.client.round_trips += 1
        out = []
        for op in self.ops:
            data = self.client.hashes.get(op[1], {})
            if op[0] == "zadd":
                zset = self.client.zsets.setdefault(op[1], {})
                changed = 0
                for member, score in op[2].items():
                    if op[3] and member not in zset:
                        continue
                    changed += int(zset.get(member) != score)
                    zset[member] = score
                out.append(changed)
            elif op[0] == "zremrangebyscore":
                zset = self.client.zsets.setdefault(op[1], {})
                gone = [m for m, score in zset.items() if score <= op[2]]
                for m in gone:
                    del zset[m]
                out.append(len(gone))
            elif op[0] == "zrange":
                zset = self.client.zsets.get(op[1], {})
                out.append(sorted(zset, key=lambda m: zset[m]))
            elif op[0] == "zscore":
                out.append(self.client.zsets.get(op[1], {}).get(op[2]))
            elif op[0] == "hgetall":
                out.append(dict(data))
            elif op[0] == "hget":
                out.append(data.get(op[2]))
            else:
                out.append([data.get(f) for f in op[2]])
        return out


class FakeRedis:
    def __init__(self):
        self.hashes = {}
        self.queue = {}
        self.active = set()
        self.round_trips = 0
        self.zrank_calls = 0
        self.zsets = {}
        self.transactions = []

    def zrange(self, key, start, end, withscores=False):
        if not withscores:
            return sorted(self.queue, key=lambda ticket_id: self.queue[ticket_id])
        zset = self.zsets.get(key, {})
        rows = sorted(zset.items(), key=lambda item: item[1])
        stop = len(rows) if end == -1 else end + 1
        return rows[start:stop] if start >= 0 else rows[max(0, len(rows) + start):stop]

    def zrank(self, _key, _member):
        self.zrank_calls += 1
        return None

    def smembers(self, _key):
        return set(self.active)

    def zcount(self, key, low, high):
        zset = self.zsets.get(key, {})
        top = float("inf") if high == "+inf" else float(high)
        return sum(1 for score in zset.values() if float(low) <= score <= top)

    def pipeline(self, transaction=False):
        self.transactions.append(transaction)
        return FakePipeline(self)


def make_queue():
    queue = queue_module.ComputeQueues(prefix="direct-test")
    client = FakeRedis()
    queue._redis_client = lambda: client
    return queue, client


def put(queue, client, ticket_id, *, queued=False, **fields):
    client.hashes[queue._ticket_key(ticket_id)] = {k: str(v) for k, v in fields.items()}
    client.active.add(ticket_id)
    if queued:
        client.queue[ticket_id] = len(client.queue)


class DirectQueueTests(unittest.TestCase):
    def test_claimable_count_skips_silent_clients_and_non_queued(self):
        queue, client = make_queue()
        now_ms = int(time.time() * 1000)
        silent = (queue.client_timeout_seconds + 30) * 1000
        put(queue, client, "a", queued=True, status="queued", last_poll_ms=now_ms)
        put(queue, client, "b", queued=True, status="queued", last_poll_ms=now_ms - silent)
        put(queue, client, "c", queued=True, status="allocating", last_poll_ms=now_ms)
        self.assertEqual(queue.queued_count("general"), 2)
        self.assertEqual(queue.claimable_queued_count("general"), 1)
        self.assertEqual(client.round_trips, 2)

    def test_allocating_missing_pods_reads_once_and_skips_positions(self):
        queue, client = make_queue()
        future = (datetime.now(timezone.utc) + timedelta(seconds=60)).isoformat()
        past = (datetime.now(timezone.utc) - timedelta(seconds=1)).isoformat()
        put(queue, client, "no-name", status="allocating", compute_pod="", allocation_deadline=future)
        put(queue, client, "listed", status="allocating", compute_pod="p-listed", allocation_deadline=future)
        put(queue, client, "unlisted", status="allocating", compute_pod="p-new", allocation_deadline=future)
        put(queue, client, "stale", status="allocating", compute_pod="", allocation_deadline=past)
        for index in range(20):
            put(queue, client, f"q{index}", queued=True, status="queued")
        missing = queue.allocating_missing_pods({"p-listed"}, "general")
        self.assertEqual(sorted(missing), ["", "p-new"])
        self.assertEqual(client.round_trips, 1)
        # 대기 티켓의 큐 위치를 읽지 않는다(포화에서 대기 수만큼 왕복이 늘던 것).
        self.assertEqual(client.zrank_calls, 0)


class ArrivalRecordTests(unittest.TestCase):
    """동적 R 의 입력: 티켓을 만들 때 도착 시각을 남기고, 최근 것만 둔다."""

    class RecordingPipeline:
        def __init__(self, client):
            self.client = client
            self.ops = []

        def __getattr__(self, name):
            def record(*args, **kwargs):
                self.ops.append((name, args, kwargs))
            return record

        def execute(self):
            for name, args, kwargs in self.ops:
                if name == "zadd":
                    zset = self.client.zsets.setdefault(args[0], {})
                    for member, score in args[1].items():
                        if kwargs.get("nx") and member in zset:
                            continue
                        zset[member] = score
                elif name == "zremrangebyrank":
                    zset = self.client.zsets.setdefault(args[0], {})
                    ordered = sorted(zset, key=lambda m: zset[m])
                    start, stop = int(args[1]), int(args[2])
                    stop = len(ordered) + stop if stop < 0 else stop
                    if stop < start:
                        continue  # Redis 와 같이 범위가 비면 지우지 않는다
                    for member in ordered[start:stop + 1]:
                        del zset[member]
            return []

    def make(self):
        queue, client = make_queue()
        client.pipeline = lambda transaction=False: self.RecordingPipeline(client)
        client.hgetall = lambda key: {}
        return queue, client

    def test_ticket_creation_records_first_arrival_once_per_ticket(self):
        queue, client = self.make()
        with patch.object(time, "time", return_value=1000.0):
            queue.tickets.create_ticket("u1", "cmd", "pod-u1", "10.0.0.1", ticket_id="t1")
        with patch.object(time, "time", return_value=1001.0):
            queue.tickets.create_ticket("u2", "cmd", "pod-u2", "10.0.0.2", ticket_id="t2")
        # 같은 티켓을 다시 만들어도 처음 시각으로 한 번만 남는다.
        with patch.object(time, "time", return_value=1005.0):
            queue.tickets.create_ticket("u1", "cmd", "pod-u1", "10.0.0.1", ticket_id="t1")
        key = queue._arrivals_key(queue.normalize_compute_type(None))
        self.assertEqual(sorted(client.zsets[key]), ["t1", "t2"])
        self.assertEqual(queue.recent_arrivals(None), [1000.0, 1001.0])

    def test_only_the_newest_arrivals_are_kept(self):
        queue, client = self.make()
        with patch.object(queue_module.ComputeQueues, "ARRIVAL_KEEP", 3):
            for index in range(5):
                with patch.object(time, "time", return_value=1000.0 + index):
                    queue.tickets.create_ticket("u", "cmd", "pod-u", "10.0.0.1", ticket_id=f"t{index}")
            key = queue._arrivals_key(queue.normalize_compute_type(None))
            self.assertEqual(sorted(client.zsets[key]), ["t2", "t3", "t4"])
            self.assertEqual(queue.recent_arrivals(None), [1002.0, 1003.0, 1004.0])


class PendingCreateRefreshTests(unittest.TestCase):
    def test_refresh_keeps_only_reservations_that_still_exist(self):
        queue, client = make_queue()
        key = queue._pending_create_key("general", "idle")
        client.zsets[key] = {"warm-a": 100.0}
        with patch.object(time, "time", return_value=200.0):
            alive = queue.refresh_pending_creates("general", ["warm-a", "warm-gone"], "idle")
        self.assertEqual(alive, {"warm-a"})
        self.assertEqual(client.zsets[key], {"warm-a": 200.0})  # 지워진 것을 되살리지 않는다
        self.assertEqual(client.round_trips, 1)
        self.assertEqual(client.transactions, [True])

    def test_pending_creates_returns_kind_and_drops_expired(self):
        queue, client = make_queue()
        client.zsets[queue._pending_create_key("general", "idle")] = {"pod-a": 950.0, "pod-old": 100.0}
        client.zsets[queue._pending_create_key("general", "request")] = {"pod-b": 990.0}
        with patch.object(time, "time", return_value=1000.0):
            pending = queue.pending_creates("general", 60.0)
        self.assertEqual(pending, {"pod-a": "idle", "pod-b": "request"})
        self.assertNotIn("pod-old", client.zsets[queue._pending_create_key("general", "idle")])
        self.assertEqual(client.round_trips, 1)

    def test_same_score_refresh_still_counts_as_alive(self):
        """ZADD XX CH 는 점수가 같으면 0 을 돌려준다. 그것을 예약 상실로 보면 안 된다."""
        queue, client = make_queue()
        key = queue._pending_create_key("general", "idle")
        client.zsets[key] = {"warm-a": 300.0}
        with patch.object(time, "time", return_value=300.0):
            alive = queue.refresh_pending_creates("general", ["warm-a"], "idle")
        self.assertEqual(alive, {"warm-a"})


class BufferPolicyTests(unittest.TestCase):
    def make(self):
        queues = SimpleNamespace(
            churn_samples=lambda *a: (_ for _ in ()).throw(RuntimeError("no shared")),
            record_churn_sample=lambda *a, **k: None,
        )
        return BufferPolicy(queues)

    def test_reserve_is_the_floor_and_demand_raises_it(self):
        self.assertEqual(BufferPolicy.desired_detail(2, 40, 10, 0), {"desired": 2, "bound_by": "reserve"})
        self.assertEqual(BufferPolicy.desired_detail(2, 40, 10, 7), {"desired": 7, "bound_by": "demand"})

    def test_room_bounds_the_target(self):
        self.assertEqual(BufferPolicy.desired_detail(2, 40, 38, 7), {"desired": 2, "bound_by": "room"})
        self.assertEqual(BufferPolicy.desired_detail(2, 40, 40, 7), {"desired": 0, "bound_by": "room"})
        self.assertEqual(BufferPolicy.desired_detail(2, 40, 45, 7), {"desired": 0, "bound_by": "room"})

    def test_window_holds_the_peak_for_the_cooldown(self):
        policy = self.make()
        with patch.object(time, "monotonic", return_value=100.0):
            policy.note_target("general", 8, 30.0)
        with patch.object(time, "monotonic", return_value=110.0):
            policy.note_target("general", 2, 30.0)
            self.assertEqual(policy.window_max("general"), 8)
        # 창(30초)이 지나면 그 최댓값을 놓는다.
        with patch.object(time, "monotonic", return_value=131.0):
            policy.note_target("general", 2, 30.0)
            self.assertEqual(policy.window_max("general"), 2)

    def test_scale_down_waits_while_a_higher_target_is_in_the_window(self):
        policy = self.make()
        with patch.object(time, "monotonic", return_value=1000.0):
            policy.note_target("general", 8, 30.0)
        with patch.object(time, "monotonic", return_value=1040.0):
            policy.note_target("general", 2, 30.0)
            # 막 보기 시작한 것은 아니다(40초 관측). 창(30초) 안의 더 높은 목표는 없다.
            self.assertIsNone(policy.cooldown_blocks_scale_down("general", 2, 30.0))
        with patch.object(time, "monotonic", return_value=1045.0):
            policy.note_target("general", 9, 30.0)
            policy.note_target("general", 2, 30.0)
            hold = policy.cooldown_blocks_scale_down("general", 2, 30.0)
        self.assertIsNotNone(hold)
        self.assertAlmostEqual(hold, 30.0, delta=0.01)

    def test_fresh_observer_waits_one_window_before_scaling_down(self):
        policy = self.make()
        with patch.object(time, "monotonic", return_value=500.0):
            policy.note_target("general", 2, 30.0)
        with patch.object(time, "monotonic", return_value=510.0):
            self.assertAlmostEqual(policy.cooldown_blocks_scale_down("general", 2, 30.0), 20.0, delta=0.01)

    def test_poisson_reserve_is_the_smallest_count_with_stockout_at_most_epsilon(self):
        # P(X >= r) <= epsilon 인 가장 작은 r. 손으로 확인한 값.
        self.assertEqual(BufferPolicy.poisson_reserve(0.0, 0.05), 0)
        self.assertEqual(BufferPolicy.poisson_reserve(0.25, 0.05), 2)   # P(X>=2)=0.026
        self.assertEqual(BufferPolicy.poisson_reserve(0.47, 0.05), 3)   # P(X>=2)=0.081, P(X>=3)=0.012
        self.assertEqual(BufferPolicy.poisson_reserve(1.0, 0.05), 4)    # P(X>=3)=0.080, P(X>=4)=0.019
        self.assertEqual(BufferPolicy.poisson_reserve(3.0, 0.05), 7)    # P(X>=6)=0.084, P(X>=7)=0.034
        # 평균 4개가 만들어지는 중: P(X>=7)=0.111, P(X>=8)=0.051, P(X>=9)=0.021, P(X>=10)=0.008.
        self.assertEqual(
            [BufferPolicy.poisson_reserve(4.0, e) for e in (0.10, 0.05, 0.01)], [8, 9, 10]
        )
        # 큰 평균에서도 넘치지 않고 평균보다 크다.
        large = BufferPolicy.poisson_reserve(200.0, 0.05)
        self.assertGreater(large, 200)
        self.assertLess(large, 240)

    def test_the_largest_share_sets_the_target(self):
        self.assertEqual(BufferPolicy.desired_detail(2, 40, 10, 0, rate=4), {"desired": 4, "bound_by": "rate"})
        self.assertEqual(BufferPolicy.desired_detail(2, 40, 10, 0, rate=1), {"desired": 2, "bound_by": "reserve"})
        self.assertEqual(
            BufferPolicy.desired_detail(2, 40, 10, 0, rate=3, overlap=5), {"desired": 5, "bound_by": "overlap"}
        )
        self.assertEqual(
            BufferPolicy.desired_detail(2, 40, 10, 6, rate=4, overlap=5), {"desired": 6, "bound_by": "demand"}
        )
        self.assertEqual(
            BufferPolicy.desired_detail(2, 40, 38, 0, rate=4, overlap=5), {"desired": 2, "bound_by": "room"}
        )
        # 두 몫을 못 구하면(None) R 과 수요만 쓴다.
        self.assertEqual(
            BufferPolicy.desired_detail(2, 40, 10, 0, rate=None, overlap=None), {"desired": 2, "bound_by": "reserve"}
        )

    def test_fixed_mode_uses_reserve_only(self):
        self.assertEqual(
            BufferPolicy.desired_detail(2, 40, 10, 7, rate=5, overlap=9, fixed=True),
            {"desired": 2, "bound_by": "reserve"},
        )
        self.assertEqual(
            BufferPolicy.desired_detail(40, 40, 10, 0, rate=5, overlap=9, fixed=True),
            {"desired": 30, "bound_by": "room"},
        )

    def test_upper_quantile_by_epsilon(self):
        # 100개에서 epsilon 0.10 은 열한 번째, 0.05 는 여섯 번째, 0.01 은 두 번째로 큰 값.
        values = list(range(1, 101))
        self.assertEqual([BufferPolicy.upper_quantile(values, e) for e in (0.10, 0.05, 0.01)], [90, 95, 99])
        # 20개뿐이면 epsilon 0.10 은 세 번째, 0.05 는 두 번째, 0.01 은 가장 큰 값.
        values = list(range(1, 21))
        self.assertEqual([BufferPolicy.upper_quantile(values, e) for e in (0.10, 0.05, 0.01)], [18, 19, 20])

    def test_overlap_counts_requests_in_the_previous_ready_time(self):
        # (t - lead, t] 안의 도착 수(자기 포함).
        self.assertEqual(BufferPolicy.overlap_counts([0, 1, 2, 3], 5.0, 4), [1, 2, 3, 4])
        self.assertEqual(BufferPolicy.overlap_counts([0, 12, 24], 5.0, 3), [1, 1, 1])
        # 정확히 lead 초 전은 넣지 않는다.
        self.assertEqual(BufferPolicy.overlap_counts([0, 5], 5.0, 2), [1, 1])
        # 마지막 last 건만 돌려주되, 그 앞의 도착도 직전 창 안이면 센다.
        self.assertEqual(BufferPolicy.overlap_counts([0, 1, 2, 3], 5.0, 2), [3, 4])
        # 순서가 섞여 들어와도 시각순으로 센다. 준비 시간 0 이어도 자기 자신은 센다.
        self.assertEqual(BufferPolicy.overlap_counts([3, 0, 2, 1], 5.0, 4), [1, 2, 3, 4])
        self.assertEqual(BufferPolicy.overlap_counts([0, 1, 2], 0.0, 3), [1, 1, 1])

    def test_upper_quantile_is_the_second_largest_of_twenty(self):
        counts = [1] * 15 + [2, 3, 4, 5, 6]
        self.assertEqual(BufferPolicy.upper_quantile(counts, 0.05), 5)
        # 20 건보다 적으면 (1 - epsilon) 분위가 가장 큰 값이 된다.
        self.assertEqual(BufferPolicy.upper_quantile([1, 3, 2], 0.05), 3)
        self.assertEqual(BufferPolicy.upper_quantile([], 0.05), 0)

    def _with_ready_times(self, seconds):
        policy = self.make()
        created = datetime(2026, 11, 30, tzinfo=timezone.utc)
        for index, value in enumerate(seconds):
            policy.note_create_time("general", f"uid-{index}", created, created + timedelta(seconds=value))
        return policy

    def test_observed_reserve_needs_ready_times(self):
        policy = self.make()
        self.assertIsNone(policy.ready_time_quantile("general"))
        self.assertIsNone(policy.observed_reserve("general", [0.0, 1.0], 2.0, 0.05))

    def test_observed_reserve_even_and_bunched_arrivals(self):
        # 준비 시간 p90 = 5초(표본 4, 5, 5)를 두 몫과 쿨다운에 같이 쓴다.
        policy = self._with_ready_times((4.0, 5.0, 5.0))
        self.assertEqual(policy.ready_time_quantile("general"), 5.0)

        # 가) 20건이 12초 간격, 지금 240초: 평균 19/240 x 5 = 0.40 -> P(X>=2)=0.061, P(X>=3)=0.008 -> 3.
        # 겹침은 모두 1.
        even = [12.0 * i for i in range(20)]
        info = policy.observed_reserve("general", even, 240.0, 0.05)
        self.assertEqual(info["arrivals_n"], 20)
        self.assertEqual(info["rate_r"], 3)
        self.assertEqual(info["overlap_r"], 1)
        self.assertEqual(info["lead_s"], 5.0)

        # 나) 같은 20건, 240초인데 6건이 4초 안에 몰림: 요청률 몫은 같고 겹침 몫은 5.
        singles = [0, 18, 35, 52, 70, 88, 104, 121, 138, 170, 187, 204, 221, 236]
        together = [150, 150.8, 151.5, 152.3, 153.1, 154.0]
        info = policy.observed_reserve("general", singles + together, 240.0, 0.05)
        self.assertEqual(info["rate_r"], 3)
        self.assertEqual(info["overlap_r"], 5)

        # 요청이 끊기면 지금 시각까지의 간격이 길어져 요청률 몫이 내려간다. 겹침 몫은 그대로다.
        info = policy.observed_reserve("general", singles + together, 600.0, 0.05)
        self.assertEqual(info["rate_r"], 2)
        self.assertEqual(info["overlap_r"], 5)
        info = policy.observed_reserve("general", singles + together, 3000.0, 0.05)
        self.assertEqual(info["rate_r"], 1)
        self.assertEqual(info["overlap_r"], 5)

    def test_each_share_uses_the_same_arrivals_for_every_epsilon(self):
        """두 몫은 epsilon 과 무관하게 같은 최근 K(기본 20) 건을 본다. epsilon 은 상한만 정한다."""
        # 초당 0.71건, 준비 8.2초(만들어지는 중 평균 5.82개).
        policy = self._with_ready_times((8.2, 8.2, 8.2))
        gap = 1.0 / 0.71
        arrivals = [0.0] * 80 + [1000.0 + gap * i for i in range(20)]
        now = 1000.0 + gap * 19
        infos = {eps: policy.observed_reserve("general", arrivals, now, eps) for eps in (0.01, 0.05, 0.10)}
        for info in infos.values():
            self.assertEqual(info["arrivals_n"], 20)
            self.assertAlmostEqual(info["rate_per_s"], 0.71)
            self.assertEqual(info["sample_size"], 20)
        # 같은 요청률에서 상한이 작을수록 더 둔다.
        # P(X>=9)=0.135, P(X>=10)=0.072, P(X>=11)=0.036, P(X>=12)=0.016, P(X>=13)=0.007.
        self.assertEqual([infos[e]["rate_r"] for e in (0.01, 0.05, 0.10)], [13, 11, 10])
        # 겹침 몫도 최근 20건만 센다. 1.41초 간격이고 준비 8.2초라 각 요청 직전 창에 자기 포함
        # 6건(5 x 1.41 = 7.0 < 8.2 < 6 x 1.41)이 들어, 0초에 몰린 80건은 세지 않는다.
        self.assertEqual([infos[e]["overlap_r"] for e in (0.01, 0.05, 0.10)], [6, 6, 6])

    def test_arrival_samples_sets_how_long_a_past_burst_is_remembered(self):
        """K 가 길면 지나간 몰림을 오래 붙잡고, 짧으면 금방 잊는다(실험 2 의 10, 20, 50 건)."""
        policy = self._with_ready_times((4.0, 5.0, 5.0))
        # 0~2초에 40건이 몰리고, 100초부터 10초 간격 20건. 지금 290초.
        burst = [0.05 * i for i in range(40)]
        steady = [100.0 + 10.0 * i for i in range(20)]
        results = {}
        for k in (10, 20, 50):
            policy.arrival_samples = k
            results[k] = policy.observed_reserve("general", burst + steady, 290.0, 0.05)
        # 10건, 20건은 몰림이 창 밖이라 겹침 몫 1, 요청률 몫은 초당 0.1건(평균 0.47개) -> P(X>=3)=0.012 -> 3.
        for k in (10, 20):
            self.assertEqual(results[k]["overlap_r"], 1)
            self.assertAlmostEqual(results[k]["rate_per_s"], 0.1)
            self.assertEqual(results[k]["rate_r"], 3)
        # 50건은 몰림 30건(겹침 수 11~40)이 아직 창 안이다. 50건의 세 번째로 큰 값 38.
        self.assertEqual(results[50]["arrivals_n"], 50)
        self.assertEqual(results[50]["overlap_r"], 38)

    def test_both_shares_wait_for_min_arrivals_then_use_what_came(self):
        # 시험 설정의 최소 표본은 3 이다(운영 10).
        policy = self._with_ready_times((4.0, 5.0, 5.0))
        info = policy.observed_reserve("general", [100.0, 100.5], 101.5, 0.05)
        self.assertIsNone(info["rate_r"])
        self.assertIsNone(info["overlap_r"])
        self.assertEqual(info["arrivals_n"], 2)
        # 최소 표본이 모이면 K 건이 다 차지 않아도 있는 만큼으로 두 몫을 다 쓴다.
        info = policy.observed_reserve("general", [100.0, 100.5, 101.0], 101.5, 0.05)
        self.assertIsNotNone(info["rate_r"])
        self.assertEqual(info["overlap_r"], 3)
        self.assertEqual(info["arrivals_n"], 3)
        # 오래된 도착은 최근 20 건 밖이면 요청률에 들지 않는다.
        old_and_recent = [0.0] * 5 + [1000.0 + 30.0 * i for i in range(20)]
        info = policy.observed_reserve("general", old_and_recent, 1600.0, 0.05)
        self.assertEqual(info["arrivals_n"], 20)
        self.assertAlmostEqual(info["rate_per_s"], 19.0 / 600.0)

    def test_ready_time_p90_for_shares_and_cooldown(self):
        policy = self.make()
        self.assertEqual(policy.cooldown_seconds("general"), 0.0)
        created = datetime(2026, 10, 11, tzinfo=timezone.utc)
        for index, seconds in enumerate((5.0, 6.0, 7.0, 20.0)):
            policy.note_create_time("general", f"uid-{index}", created, created + timedelta(seconds=seconds))
        # 같은 파드의 Ready 이벤트는 한 번만 센다.
        policy.note_create_time("general", "uid-0", created, created + timedelta(seconds=99))
        self.assertEqual(policy.create_time_seconds("general"), 20.0)
        self.assertEqual(policy.ready_time_quantile("general"), 20.0)
        self.assertEqual(policy.cooldown_seconds("general"), 20.0)
        # 두 몫도 같은 p90(5, 6, 7, 20 -> 20)을 쓴다. 느린 파드 하나만 끝나도 오른다(평균이면 9.5).
        info = policy.observed_reserve("general", [0.0, 1.0, 2.0, 3.0], 4.0, 0.05)
        self.assertEqual(info["lead_s"], 20.0)


if __name__ == "__main__":
    unittest.main()
