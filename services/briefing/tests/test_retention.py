"""오래된 기록 정리(DailyCleanup)가 언제 몇 번 지우는지 가짜 저장소로 확인한다."""
from datetime import datetime, timedelta, timezone

from briefing.retention import DailyCleanup

KST = timezone(timedelta(hours=9))
DAY = datetime(2026, 12, 1, tzinfo=KST)


class FakeStore:
    def __init__(self, fail=False):
        self.cutoffs = []
        self.fail = fail

    def delete_before(self, cutoff):
        self.cutoffs.append(cutoff)
        if self.fail:
            raise RuntimeError("db down")
        return 3, 1


def test_nothing_is_deleted_before_the_cleanup_time():
    store = FakeStore()
    DailyCleanup(store).on_tick(DAY.replace(hour=19, minute=59, second=59))
    assert store.cutoffs == []


def test_deletes_once_a_day_after_the_cleanup_time_with_a_30_day_cutoff():
    store = FakeStore()
    cleanup = DailyCleanup(store)
    first = DAY.replace(hour=20)
    cleanup.on_tick(first)
    cleanup.on_tick(first + timedelta(seconds=1))
    cleanup.on_tick(DAY.replace(hour=23, minute=59))
    assert store.cutoffs == [first - timedelta(days=30)]
    next_day = first + timedelta(days=1)
    cleanup.on_tick(next_day)
    assert store.cutoffs[-1] == next_day - timedelta(days=30) and len(store.cutoffs) == 2


def test_the_day_is_judged_in_korean_time():
    store = FakeStore()
    # UTC 11:30은 한국 시간 20:30이라 지운다.
    DailyCleanup(store).on_tick(datetime(2026, 12, 1, 11, 30, tzinfo=timezone.utc))
    assert len(store.cutoffs) == 1


def test_a_failure_is_not_raised_and_is_not_retried_the_same_day():
    store = FakeStore(fail=True)
    cleanup = DailyCleanup(store)
    cleanup.on_tick(DAY.replace(hour=20))
    cleanup.on_tick(DAY.replace(hour=21))
    assert len(store.cutoffs) == 1
    cleanup.on_tick(DAY.replace(hour=20) + timedelta(days=1))
    assert len(store.cutoffs) == 2
