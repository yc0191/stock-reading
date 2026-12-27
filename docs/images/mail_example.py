"""README의 마감 후 판 메일 그림(docs/images/mail-post-close.png)에 쓸 HTML을 가짜 값으로 만든다.

브리핑의 실제 판 작성 코드(DailyCore)와 테스트용 가짜(시세처리기·뉴스 응답, LLM, 멤버, 작업 기록)를 써서 실제 메일과 같은 HTML이 나온다.
값은 모두 가짜(지어낸 이름, TEST 코드, example.test 링크)다.
실행: services/briefing/.venv/bin/python docs/images/mail_example.py <출력 폴더>
그림은 docs/images/mail_figure.sh가 이 HTML을 브라우저로 폭 720px에 찍어 만든다. README에는 '그날 급변동'까지만 담고,
그 아래 안내 문구와 출처 목록은 잘라 낸다.
"""
import json
import random
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "services/briefing/tests"))
sys.path.insert(0, str(ROOT / "services/briefing/src"))

from briefing.daily_jobs import DailyCore
from briefing.daily_report import DailyLlmWriter
from fake_members import FakeMembers, member
from fake_news import answer_news, article
from test_daily_jobs import POST_CLOSE_JOB, Details, FakeLlm, Requests, daily_response, etf_v2, etf_v2_missing, \
    published, tick, WORLD_C, EXCHANGE, MARKET
from test_daily_review import seed_morning, seed_move
from test_move_figures import index_row, fx_row, response
from briefing.move_figures import KOSPI_NAME, KOSDAQ_NAME

KST = timezone(timedelta(hours=9))
AT = datetime(2026, 10, 20, 17, 0, tzinfo=KST)
FETCHED = "2026-10-20T16:30:02+09:00"


def intraday_series(rate, prev_close, seed):
    """09:00부터 15:20까지 10분마다의 가짜 장중 흐름. 정해 둔 씨앗으로 오르내리다 그날 등락률(rate)로 끝난다(마감 후 판 장중 흐름 그래프)."""
    rng, final, walk = random.Random(seed), float(rate), [0.0]
    for _ in range(38):
        walk.append(walk[-1] + rng.gauss(0, 0.22))
    points = []
    for n, w in enumerate(walk):
        share = n / 38
        # 무작위 걸음을 끝값에 맞게 기울여, 출렁임은 남기고 마감 등락률로 끝나게 한다.
        value = w - walk[-1] * share + final * share
        at = datetime(2026, 10, 20, 9, 0, 58, tzinfo=KST) + timedelta(minutes=10 * n)
        points.append({"at": at.isoformat(), "price": f"{prev_close * (1 + value / 100):.0f}",
                       "rateVsPrevClose": f"{value:.2f}"})
    return {"status": "present", "prevClose": str(prev_close), "truncated": False, "points": points}


def etf(symbol, name, rate, prev_close, members=(), seed=0):
    item = etf_v2(symbol, name, fetched=FETCHED, rate=rate)
    close = round(prev_close * (1 + float(rate) / 100))
    # 기간 종가(dailyCloses)는 넣지 않는다. 1개월·6개월 흐름 그래프까지 담으면 README 그림이 너무 길어진다.
    item.update(date="20261020", close=str(close), prevClose=str(prev_close),
                intradaySeries=intraday_series(rate, prev_close, seed))
    item["etf"]["members"] = [{"market": m[0], "symbol": m[1], "rank": i + 1, "name": m[2], "weight": m[3]}
                              for i, m in enumerate(members)]
    return item


def fallback(symbol, name, rate, prev_close, price):
    """일봉을 받지 못해 시세처리기가 장중 마지막 시세로 계산해 준 하루 등락."""
    item = etf_v2_missing(symbol, "no-daily-price-in-range", name=name)
    item.update(prevClose=str(prev_close), rate=rate,
                intradayFallback={"price": str(price), "receivedAt": "2026-10-20T15:29:58+09:00"})
    return item


# 이름·코드·가격은 모두 지어낸 값이다(TEST 코드, 실재하지 않는 이름). 반도체 ETF 둘과 미국 기술 ETF가 함께 올라
# '눈에 띄는 점'(같은 방향 묶음)이 되고, 미국 기술 ETF는 비중 상위 미국 종목의 직전 장 등락이 커서 구성 종목 줄이 붙는다.
# 2차전지 ETF는 근거가 약한 경우이고, 달러채 ETF는 일봉을 받지 못한 경우라 흐름 그래프에 선이 없다.
ETFS = [etf("TEST01", "샘플 반도체TOP10", "2.84", 17925, [("KR", "TEST900", "알파반도체", "24.1"),
                                                         ("KR", "TEST901", "베타메모리", "17.3")], seed=7),
        etf("TEST04", "샘플 반도체소부장", "2.21", 9135, [("KR", "TEST902", "감마장비", "12.6")], seed=23),
        etf("TEST02", "샘플 미국테크TOP10", "2.06", 15035, [("US", "FAKEA", "ALPHA SEMI", "14.2"),
                                                            ("US", "FAKEB", "BETA CLOUD", "11.8")], seed=37),
        etf("TEST05", "샘플 미국S&P500", "0.41", 21360, seed=41),
        etf("TEST06", "샘플 2차전지핵심소재", "-1.35", 7925, seed=53),
        fallback("TEST03", "샘플 미국달러단기채", "-0.20", 12570, 12545)]

POST_CLOSE_OUT = json.dumps({
    "summary": ["코스피는 +1.12% 오른 2,684.30, 코스닥은 +0.64% 오른 846.15에 마감했고, 반도체 업종이 지수 상승을 이끌었습니다.",
                "직전 미국 장에서 기술주 지수가 강세였고 원/달러 환율은 1,384.20원으로 −0.38% 내려, 미국 자산 ETF의 원화 환산 "
                "상승 폭은 줄었습니다."],
    "etfs": [
        {"symbol": "TEST01", "reason": "비중 1위 알파반도체가 4분기 메모리 가격 상승 전망과 함께 4% 넘게 올랐고, 반도체 수출이 "
                                       "전년 대비 20% 이상 늘었다는 집계가 이어지며 업종 전반이 강세였습니다. 수출 증가 폭은 "
                                       "보도에 따라 20~25%로 엇갈립니다.", "refs": ["a1", "a4", "E1"], "weak": False, "shortfall": ""},
        {"symbol": "TEST04", "reason": "구성 종목 감마장비가 해외 고객사와 1,200억 원 규모 장비 공급 계약을 맺었다고 공시했고, "
                                       "반도체 설비 투자 확대 기대가 함께 반영됐을 수 있습니다.", "refs": ["a5", "E2"],
         "weak": False, "shortfall": ""},
        {"symbol": "TEST02", "reason": "직전 미국 장에서 비중 상위 반도체·클라우드 종목이 실적 기대에 함께 올랐고 기술주 지수도 "
                                       "강세였지만, 원/달러 환율 하락이 원화 가격 상승 폭을 줄였을 수 있습니다(환율 이슈 참고).",
         "refs": ["M1", "M2", "B2", "B3"], "weak": False, "shortfall": ""},
        {"symbol": "TEST05", "reason": "직전 미국 장에서 대형주 지수가 소폭 올랐으나 환율 하락분이 상쇄해 하루 등락은 작았을 수 "
                                       "있습니다(환율 이슈 참고).", "refs": ["B2", "B3"], "weak": False, "shortfall": ""},
        {"symbol": "TEST06", "reason": "전기차 판매 둔화 우려가 다시 제기됐다는 보도가 있어 소재 종목 투자 심리가 약했을 수 있습니다.",
         "refs": ["a6"], "weak": True, "shortfall": "담긴 소재 종목의 개별 등락을 직접 다룬 기사나 공시가 더 있어야 합니다."},
        {"symbol": "TEST03", "reason": "원/달러 환율이 −0.38% 내려 달러 자산의 원화 가격이 소폭 낮아졌을 수 있습니다(환율 이슈 참고).",
         "refs": ["B3"], "weak": False, "shortfall": ""}],
    "notables": [{"statement": "반도체·기술 ETF 셋이 함께 2% 넘게 올라, 한 종목의 일이라기보다 반도체 업종 전체의 흐름이었습니다.",
                  "refs": ["E1", "E2", "E3"], "weak": False, "shortfall": ""}],
    "reviews": [
        {"symbol": "TEST01", "reason": "아침에 본 메모리 가격 상승 전망이 장중 수출 집계로 이어지며 상승 예상이 맞았을 수 있습니다.",
         "refs": ["a1", "a4"], "weak": False, "shortfall": ""},
        {"symbol": "TEST02", "reason": "직전 미국 장의 기술주 강세가 이어져 상승 예상이 맞았지만, 환율 하락으로 오름폭은 예상보다 "
                                       "작았을 수 있습니다.", "refs": ["M1", "B2", "B3"], "weak": False, "shortfall": ""},
        {"symbol": "TEST06", "reason": "아침에는 뚜렷한 재료가 없어 보합으로 봤지만, 오후 전기차 수요 둔화 보도 뒤 낙폭이 커졌을 수 "
                                       "있습니다.", "refs": ["a6"], "weak": False, "shortfall": ""}],
    "fxIssue": {"statement": "원/달러 환율은 1,384.20원으로 전일 대비 5.30원(−0.38%) 내렸고, 수출 기업의 달러 매도와 외국인 "
                             "순매수가 원화 강세 요인으로 거론돼 미국 자산에 투자하는 ETF의 원화 가격을 낮췄을 수 있습니다.",
                "refs": ["B3", "a7"], "weak": False, "shortfall": ""},
    "rateIssue": {"statement": "국고채 3년물 금리가 연 2.61%로 0.03%p 올랐다는 보도가 있었으나, 채권형 ETF의 하루 등락에 준 "
                               "영향은 크지 않았을 수 있습니다.", "refs": ["a3"], "weak": False, "shortfall": ""},
    "insufficientEvidence": False}, ensure_ascii=False)


def news(article_id, title, published_at, publisher, etf_name):
    """가짜 기사. 데일리 판은 제목·요약에 ETF 이름이나 구성 종목 이름이 없는 기사를 근거에서 빼므로(daily_relevance)
    요약에 ETF 이름을 넣는다. 요약은 메일에 나오지 않는다."""
    return {**article(article_id, title, published_at, publisher=publisher), "summary": f"{etf_name} 관련 보도"}


def post_close_html():
    requests, details = Requests(), Details()
    seed_morning(details, [("TEST01", "상승"), ("TEST02", "상승"), ("TEST06", "보합")])
    # 그날 급변동: 보유 ETF 하나와 포트폴리오의 국내 주식 하나
    seed_move(details, "TEST01", datetime(2026, 10, 20, 10, 12, tzinfo=KST), 2.2, True, "TEST-MOVE-1")
    seed_move(details, "TEST900", datetime(2026, 10, 20, 13, 47, tzinfo=KST), 4.3, True, "TEST-MOVE-2")
    members = FakeMembers((member(1, ("TEST01", "TEST04", "TEST02", "TEST05", "TEST06", "TEST03"),
                                  stocks=(("TEST900", "알파반도체"),)),))
    core = DailyCore(requests, requests.api, DailyLlmWriter(FakeLlm(POST_CLOSE_OUT), 1), details, members=members)
    core.on_collection_ready(tick(POST_CLOSE_JOB, AT), AT)
    background = [WORLD_C,
                  {**EXCHANGE, "response": response([fx_row(value="     1384.2000", change="       -5.3000",
                                                            rate="     -0.38")])},
                  {**MARKET, "fetchedAt": "2026-10-20T16:30:05+09:00",
                   "response": response([index_row(KOSPI_NAME, "  2684.30", "    29.73", "   1.12", "2"),
                                         index_row(KOSDAQ_NAME, "   846.15", "     5.38", "   0.64", "2")])}]
    close_rates = [{"ticker": t, "date": "20261019", "closeAt": "2026-10-20T05:00:00+09:00", "rate": r,
                    "fetchedAt": "2026-10-20T08:30:02+09:00"} for t, r in (("FAKEA", "3.10"), ("FAKEB", "3.40"))]
    core.api.reply(daily_response(etfs=ETFS, close_rates=close_rates, background=background), AT)
    semi, parts, tech, battery, dollar = (e["etf"]["name"] for e in (ETFS[0], ETFS[1], ETFS[2], ETFS[4], ETFS[5]))
    articles = {
        "TEST01": [news("a1", "4분기 메모리값 상승·수출 25%↑ 전망…알파반도체 4%대 강세", "2026-10-20T10:00:00+09:00", "TEST 경제", semi),
                   news("a4", "반도체 수출 전년 대비 22% 증가…\"예상보다 빠른 회복\"", "2026-10-20T11:20:00+09:00", "TEST 산업",
                        semi)],
        "TEST04": [news("a5", "감마장비, 1,200억 원 규모 반도체 장비 공급 계약 공시", "2026-10-20T13:05:00+09:00", "TEST 경제",
                        parts)],
        "TEST02": [news("a2", "美 기술주 강세 마감…ALPHA SEMI 실적 기대에 3%↑", "2026-10-20T07:00:00+09:00", "TEST 글로벌", tech)],
        "TEST06": [news("a6", "전기차 판매 둔화 우려 재부각…2차전지 소재주 약세", "2026-10-20T14:10:00+09:00", "TEST 산업",
                        battery)],
        "TEST03": [news("a3", "국고채 3년물 연 2.61%…0.03%p 상승", "2026-10-20T15:40:00+09:00", "TEST 채권", dollar),
                   news("a7", "원/달러 환율 5.3원 내린 1,384.2원 마감…외국인 순매수", "2026-10-20T15:45:00+09:00", "TEST 경제",
                        dollar)]}
    answer_news(core, requests, AT, articles=articles)
    [event] = published(requests)
    payload = event.value["payload"]
    body = payload.get("html") or ""
    for image in payload.get("images", []):
        body = body.replace(f"cid:{image['contentId']}", f"data:{image['contentType']};base64,{image['data']}")
    # README에는 그날 급변동까지만 보인다(안내 문구와 출처 목록은 뺌).
    cut = body.rfind("<p", 0, body.index("※ 투자 조언"))
    return body[:cut] + "</div></body></html>"


if __name__ == "__main__":
    Path(sys.argv[1], "mail-post-close.html").write_text(post_close_html(), encoding="utf-8")
