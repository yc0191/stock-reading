"""오래된 기록 정리를 실제 Postgres에서 지운 뒤 다시 읽어 확인한다.

BRIEFING_IT_DB_URL·BRIEFING_IT_DB_USER·BRIEFING_IT_DB_PASSWORD가 모두 있을 때만 실행하고, 없으면 건너뛴다.
대상은 Flyway가 briefing 스키마에 services/briefing/db/migration을 적용해 둔 테스트 전용 DB라고 가정한다(scripts/test-all.sh가 준비한다).
"""
import json
import os
import uuid
from datetime import datetime, timedelta, timezone

import pytest

from briefing.job_log import EntryType, JobKind, JobLogEntry, JobStart
from briefing.job_log_store import LOG_TABLE, RUN_TABLE, PostgresJobLog, psycopg_connector
from briefing.retention import PostgresRetention
from briefing.status import CollectionRecord
from briefing.status_store import COLLECTION_TABLE, PostgresStatusStore

_VARS = ("BRIEFING_IT_DB_URL", "BRIEFING_IT_DB_USER", "BRIEFING_IT_DB_PASSWORD")

pytestmark = pytest.mark.skipif(
    not all(os.environ.get(name, "").strip() for name in _VARS),
    reason="실제 DB 테스트: BRIEFING_IT_DB_URL·BRIEFING_IT_DB_USER·BRIEFING_IT_DB_PASSWORD 가 없음",
)

KST = timezone(timedelta(hours=9))
# 정리는 기준 시각보다 앞선 줄을 모두 지우므로, 다른 DB 테스트가 쓰는 날짜(2001년 등)보다 앞선 날짜만 쓴다.
CUTOFF = datetime(1990, 2, 1, tzinfo=KST)
OLD = CUTOFF - timedelta(days=1)
KEPT = CUTOFF


@pytest.fixture(scope="module")
def connect():
    from psycopg.conninfo import make_conninfo

    conninfo = make_conninfo(os.environ["BRIEFING_IT_DB_URL"], user=os.environ["BRIEFING_IT_DB_USER"],
                             password=os.environ["BRIEFING_IT_DB_PASSWORD"])
    return psycopg_connector(conninfo)


def count(connect, sql, params):
    connection = connect()
    try:
        with connection.cursor() as cursor:
            cursor.execute(sql, params)
            return cursor.fetchone()[0]
    finally:
        connection.close()


def test_only_rows_before_the_cutoff_are_deleted_and_job_runs_stay(connect):
    logs = PostgresJobLog(connect=connect, sleep=lambda _s: None)
    status = PostgresStatusStore(connect=connect, sleep=lambda _s: None)
    job_id = str(uuid.uuid4())
    assert logs.start(JobStart(job_id, JobKind.MOVE, json.dumps({"eventId": job_id}), {"k": "v"}, OLD)) is True
    for at in (OLD, KEPT):
        assert logs.record(JobLogEntry(job_id=job_id, entry_type=EntryType.RESENT, stage="market.history",
                                       reason="resent-after-timeout", occurred_at=at, attempts=1)) is True
    old, kept = (CollectionRecord(str(uuid.uuid4()), "collect-news", at, at, at, 1, (), None, "{}")
                 for at in (OLD, KEPT))
    assert status.save_collection(old) is True and status.save_collection(kept) is True

    deleted_logs, deleted_collections = PostgresRetention(connect).delete_before(CUTOFF)

    assert deleted_logs == 1 and deleted_collections == 1
    assert count(connect, f"SELECT count(*) FROM {LOG_TABLE} WHERE job_id = %s AND occurred_at = %s",
                 (job_id, KEPT)) == 1
    assert count(connect, f"SELECT count(*) FROM {LOG_TABLE} WHERE job_id = %s", (job_id,)) == 1
    assert count(connect, f"SELECT count(*) FROM {COLLECTION_TABLE} WHERE event_id IN (%s, %s)",
                 (old.event_id, kept.event_id)) == 1
    assert count(connect, f"SELECT count(*) FROM {COLLECTION_TABLE} WHERE event_id = %s", (kept.event_id,)) == 1
    # 작업 기록(job_run)은 작업 로그가 지워져도 남는다.
    assert count(connect, f"SELECT count(*) FROM {RUN_TABLE} WHERE job_id = %s", (job_id,)) == 1
