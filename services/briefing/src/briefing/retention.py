"""오래된 작업 로그와 수집 완료 기록을 지운다(보관 기간은 docs/dev/briefing.md "작업 기록 보기").

DB 연결은 connect 함수로 주입받는다. 테이블은 Flyway(services/briefing/db/migration)가 먼저 만들어 둔다.
"""
from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import date, datetime
from typing import Callable, Protocol

from briefing.compose import KST
from briefing.config import DEFAULT_STORE_SETTINGS, StoreSettings
from briefing.job_log_store import LOG_TABLE, Connection
from briefing.status_store import COLLECTION_TABLE

log = logging.getLogger("briefing.retention")

DELETE_LOG_SQL = f"DELETE FROM {LOG_TABLE} WHERE occurred_at < %s"
DELETE_COLLECTION_SQL = f"DELETE FROM {COLLECTION_TABLE} WHERE finished_at < %s"


class RetentionPort(Protocol):
    def delete_before(self, cutoff: datetime) -> tuple[int, int]: ...


@dataclass
class PostgresRetention:
    connect: Callable[[], Connection]

    def delete_before(self, cutoff: datetime) -> tuple[int, int]:
        """cutoff보다 앞선 줄을 지우고 (작업 로그 수, 수집 완료 기록 수)를 돌려준다."""
        connection = self.connect()
        try:
            # 두 표를 한 트랜잭션으로 지운다. 하나만 지워지고 끝나는 일이 없게 하려는 것이다.
            with connection.cursor() as cursor:
                cursor.execute(DELETE_LOG_SQL, (cutoff,))
                logs = cursor.rowcount
                cursor.execute(DELETE_COLLECTION_SQL, (cutoff,))
                collections = cursor.rowcount
            connection.commit()
        finally:
            connection.close()
        return logs, collections


@dataclass
class DailyCleanup:
    """하루 한 번, 정한 시각이 지난 첫 확인 때 지운다. 재시작하면 그날 한 번 더 지우지만 지울 줄이 없어 결과는 같다."""
    store: RetentionPort
    settings: StoreSettings = DEFAULT_STORE_SETTINGS
    done_on: date | None = None

    def on_tick(self, now: datetime) -> None:
        local = now.astimezone(KST)
        if local.time() < self.settings.cleanup_at or self.done_on == local.date():
            return
        # 실패해도 그날은 다시 하지 않는다. 다시 하면 1초마다 같은 실패 로그가 쌓이고, 다음 날 지우면 그만이다.
        self.done_on = local.date()
        try:
            logs, collections = self.store.delete_before(now - self.settings.log_retention)
        except Exception as error:  # noqa: BLE001 - 정리 실패가 브리핑을 멈추지 않게 한다
            # 예외 메시지에는 접속 정보가 섞일 수 있어 종류 이름만 남긴다.
            log.warning("deleting old job logs failed: %s", type(error).__name__)
            return
        log.info("deleted old records: job_log=%d collection_completed=%d", logs, collections)
