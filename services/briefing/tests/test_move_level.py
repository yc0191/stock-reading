"""급변동 레벨 판단(상·중)과 레벨 상의 머리말·비교 숫자. 가짜 응답과 규칙 기반 작성기로 변동 1건을 끝까지 돌린다.

레벨은 market.move의 레벨 칸(level)으로 정한다: high면 상, mid면 중이다. 칸이 없는 옛 이벤트는 감지 유형으로 읽는다:
prevCloseHigh면 상, 그 밖(window, prevClose, 감지 유형 없는 이전 형식)은 중이다.
중이 대표 기사를 고르는 흐름은 test_jobs.py가, 대표 기사 고르기 규칙은 test_move_representative.py가 본다.
"""
import json

import pytest

from briefing.config import DEFAULT_SETTINGS, CoreSettings
from briefing.job_log import LEVEL_HIGH, LEVEL_MID, level_of, level_of_input, parse_move_run
from briefing.move_job import parse_move
from briefing.report_stage import _today_first_entry
from briefing.move_evidence import build_llm_input
from briefing.move_figures import comparison_facts
from test_move_compare import T, comparison, move, rule_based_text, run
from datetime import timedelta


@pytest.mark.parametrize("level, detection_type, expected", [
    # 레벨 칸이 있으면 감지 유형과 상관없이 칸이 정한다.
    ("high", "window", LEVEL_HIGH), ("mid", "window", LEVEL_MID), ("mid", "prevCloseHigh", LEVEL_MID),
    ("high", None, LEVEL_HIGH),
    # 칸이 없는 옛 이벤트는 감지 유형으로 읽는다: prevCloseHigh만 상이다.
    (None, "prevCloseHigh", LEVEL_HIGH), (None, "window", LEVEL_MID), (None, "prevClose", LEVEL_MID),
    (None, None, LEVEL_MID), (None, "somethingNew", LEVEL_MID),
    # 모르는 레벨 값은 중이다. 리포트와 메일은 상으로 정해진 값에만 나간다.
    ("somethingNew", "prevCloseHigh", LEVEL_MID), ("", None, LEVEL_MID)])
def test_the_level_field_decides_and_old_events_fall_back_to_the_detection_type(level, detection_type, expected):
    assert level_of(level, detection_type) == expected


def test_a_move_event_gets_its_level_from_the_level_field():
    assert parse_move(move(detection="window", level="high"), None).level == LEVEL_HIGH
    assert parse_move(move(detection="window", level="mid"), None).level == LEVEL_MID
    # 칸이 없는 옛 이벤트
    assert parse_move(move(detection="prevCloseHigh", level=None), None).level == LEVEL_HIGH
    assert parse_move(move(detection="window", level=None), None).level == LEVEL_MID
    assert parse_move(move(detection=None, level=None), None).level == LEVEL_MID


def test_the_job_run_row_reads_the_same_level_from_the_stored_input():
    target = json.dumps({"symbol": "TEST01", "moveAt": "2026-10-20T14:39:00+09:00"})
    for level, detection, expected in (("high", "window", LEVEL_HIGH), ("mid", "window", LEVEL_MID),
                                       (None, "prevCloseHigh", LEVEL_HIGH), (None, "window", LEVEL_MID),
                                       (None, None, LEVEL_MID)):
        payload = {"symbol": "TEST01", "changePercent": 7.1, **({"detectionType": detection} if detection else {}),
                   **({"level": level} if level else {})}
        raw = json.dumps({"payload": payload})
        assert parse_move_run("j1", raw, target, "succeeded", None, None).level == expected
        assert level_of_input(raw) == expected
    # 입력을 읽을 수 없는 줄은 중으로 본다(리포트를 만들지 않은 줄처럼 보인다).
    assert parse_move_run("j2", "{}", target, "succeeded", None, None).level == LEVEL_MID


def test_a_new_high_move_event_makes_the_window_title_with_ten_minutes():
    # 새 이벤트는 감지 유형이 window이고 레벨이 high다. 구간이 10분이라 '10분 새'까지 쓴다.
    ready = run(move(detection="window", level="high", today=-5.0, change=-4.2, previous=10_000, price=9_580,
                     detected=T + timedelta(minutes=10)))

    assert rule_based_text(ready)["text"].split("\n")[0] == (
        "[TEST01] 14:39 기준 오늘 -5.00%(14:49 감지 기준) · 10분 새 -4.20% 하락 (10,000 → 9,580)")
    assert _today_first_entry(ready, DEFAULT_SETTINGS) == {
        "todayChangePercent": -5.0, "moveMinutes": 10, "detectedAt": "2026-10-20T14:49:00+09:00"}


def test_the_first_high_move_headline_starts_with_the_today_change_only():
    # 첫 상은 기준가가 전일 종가라 기준가 대비 변동률과 오늘 등락률이 같다.
    ready = run(move(change=-7.2, previous=10_000, price=9_280, detection="prevCloseHigh", level="high", today=-7.2))

    first = rule_based_text(ready)["text"].split("\n")[0]

    assert first == "[TEST01] 14:39 기준 오늘 -7.20% 하락 (10,000 → 9,280)"
    assert _today_first_entry(ready, DEFAULT_SETTINGS) == {"todayChangePercent": -7.2, "baseKind": "prevClose"}


def test_a_later_high_move_headline_adds_the_change_against_the_base_price():
    ready = run(move(change=-7.53, previous=9_300, price=8_600, detection="prevCloseHigh", level="high", today=-14.0))

    first = rule_based_text(ready)["text"].split("\n")[0]

    assert first == "[TEST01] 14:39 기준 오늘 -14.00% · 기준가 대비 -7.53% 하락 (9,300 → 8,600)"
    assert _today_first_entry(ready, DEFAULT_SETTINGS) == {"todayChangePercent": -14.0, "baseKind": "earlierMove"}


def test_a_high_move_that_turns_against_the_day_is_a_rebound_and_a_missing_today_change_keeps_the_old_headline():
    rebound = run(move(change=7.1, previous=10_000, price=10_710, detection="prevCloseHigh", level="high", today=-2.0))
    unknown = run(move(change=7.1, previous=10_000, price=10_710, detection="prevCloseHigh", level="high", today=None))

    assert rule_based_text(rebound)["text"].split("\n")[0] == (
        "[TEST01] 14:39 기준 오늘 -2.00% · 기준가 대비 +7.10% 반등 (10,000 → 10,710)")
    assert rule_based_text(unknown)["text"].split("\n")[0] == "[TEST01] 14:39 기준 상승 +7.10% (10,000 → 10,710), 기준가 대비"
    assert _today_first_entry(unknown, DEFAULT_SETTINGS) == {}


def test_a_high_move_reports_the_base_price_move_but_compares_the_today_change_with_the_market():
    ready = run(move(change=-7.2, previous=10_000, price=9_280, detection="prevCloseHigh", level="high", today=-2.0))

    facts = comparison_facts(ready)

    # 기준가 대비 -7.20%는 코스피 하루 등락과 기간이 달라 빼지 않는다. 오늘 등락 -2.00에서 코스피 -1.45를 뺀다.
    assert "오늘 등락률이 코스피종합 등락률보다 0.55%p 낮습니다 (차이 -0.55%p, 시세 자료로 코드가 계산)." in facts
    assert not any("5.75" in fact for fact in facts)
    assert build_llm_input(ready)["todayChangePercent"] == -2.0
    assert build_llm_input(ready)["changePercent"] == -7.2


def test_a_high_move_without_the_today_change_makes_no_market_comparison():
    facts = comparison_facts(run(move(change=7.1, previous=10_000, price=10_710, detection="prevCloseHigh", level="high",
                                      today=None)))

    assert not any("코스피종합 등락률" in fact or "코스닥종합 등락률" in fact for fact in facts)


def test_the_report_pause_settings_do_not_exist_any_more():
    names = [f for f in CoreSettings.__dataclass_fields__ if "pause" in f]
    assert names == []
