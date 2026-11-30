"""아침 판의 '전 거래일 급변동' 칸: 전 거래일 하루의 급변동을 마감 후 판 '그날 급변동'과 같은 줄 모양으로 싣는다.
전 거래일은 판 날짜 전 마지막 시장종합의 마감일이고, 정할 수 없으면 칸을 만들지 않는다. 외부 의존은 모두 가짜다."""
from datetime import datetime

from briefing.config import DailySettings
from briefing.daily_jobs import DailyCore
from briefing.daily_report import DailyLlmWriter
from fake_members import FakeMembers, member
from fake_news import answer_news
from test_daily_jobs import KST, MORNING_AT, FakeLlm, Requests, daily_response, morning_output, published, tick, Details
from test_daily_kr_prev import UNTIL
from fake_api import prev_market_background
from test_daily_review import seed_move

TITLE = "■ 전 거래일 급변동"
PREV_DAY = datetime(2026, 10, 19, 10, 15, tzinfo=KST)   # 월요일: 화요일 아침 판의 전 거래일


def run_morning(details, prev="default", members=None):
    requests = Requests()
    core = DailyCore(requests, requests.api, DailyLlmWriter(FakeLlm(morning_output(symbols=("TEST01",))), 3), details,
                     DailySettings(), members=FakeMembers(members) if members is not None else FakeMembers())
    core.api.prev_market = None if prev == "default" else prev
    core.on_collection_ready(tick(), MORNING_AT)
    core.api.reply(daily_response(), MORNING_AT)
    answer_news(core, requests, MORNING_AT)
    [event] = published(requests)
    return event.value["payload"]


def column(payload):
    return payload["text"].split(TITLE)[1].split("※ 투자 조언")[0]


def test_the_previous_trading_days_moves_are_listed_with_the_same_lines_as_the_post_close_mail():
    details = Details()
    seed_move(details, "TEST01", PREV_DAY, 4.2, True, "TEST-PM-1")
    seed_move(details, "TEST01", datetime(2026, 10, 19, 13, 20, tzinfo=KST), -4.5, False, "TEST-PM-2")
    # 그 전날과 판 날짜 당일 변동은 싣지 않는다.
    seed_move(details, "TEST03", datetime(2026, 10, 16, 11, 0, tzinfo=KST), 4.1, True, "TEST-PM-3")
    seed_move(details, "TEST04", datetime(2026, 10, 20, 8, 30, tzinfo=KST), 4.3, True, "TEST-PM-4")

    payload = run_morning(details)

    moves = column(payload)
    assert "  - 10:15 TEST01 오늘 +4.20% · 메일 보냄" in moves
    assert "  - 13:20 TEST01 오늘 −4.50% · 리포트 실패" in moves
    assert "TEST03" not in moves and "TEST04" not in moves
    assert "■ 전 거래일 급변동" in payload["html"] and "메일 보냄" in payload["html"]


def test_a_day_without_moves_says_none_and_an_unreadable_log_says_so():
    assert column(run_morning(Details())).strip() == "- 없음"
    assert "기록을 읽지 못했습니다" in column(run_morning(Details(fail_reads=True)))


def test_the_column_is_left_out_when_the_previous_trading_day_cannot_be_decided():
    details = Details()
    seed_move(details, "TEST01", PREV_DAY, 4.2, True, "TEST-PM-1")
    # 장중에 받은 시장종합뿐이라 마감 값이 없다. 달력으로 전 거래일을 짐작하지 않는다.
    intraday = prev_market_background(UNTIL.isoformat(), fetched_at="2026-10-19T12:00:00+09:00")

    payload = run_morning(details, prev=intraday)

    assert TITLE not in payload["text"] and "전 거래일 급변동" not in payload["html"]


def test_a_member_only_sees_the_moves_of_their_own_etfs_and_stocks():
    details = Details()
    seed_move(details, "TEST01", PREV_DAY, 4.2, True, "TEST-PM-1")
    seed_move(details, "TEST02", datetime(2026, 10, 19, 11, 0, tzinfo=KST), 4.4, True, "TEST-PM-2")
    mine = (member(1, held=("TEST01",), stocks=(("TEST05", "TEST 주식"),)),)
    seed_move(details, "TEST05", datetime(2026, 10, 19, 14, 0, tzinfo=KST), -4.1, True, "TEST-PM-5")

    moves = column(run_morning(details, members=mine))

    assert "TEST01" in moves and "TEST 주식(TEST05)" in moves and "TEST02" not in moves
