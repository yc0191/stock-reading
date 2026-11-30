import json
from datetime import datetime, timedelta

import pytest

from briefing.compose import KST
from briefing.events import RESEARCH_JOB_KINDS, research_request_event
from briefing.move_job import parse_move
from contracts import CONTRACTS_DIR, sample, validate

NOW = datetime(2026, 10, 20, 16, 1, 0, tzinfo=KST)


def test_committed_move_sample_matches_its_schema():
    assert validate("market.move.v1.schema.json", sample("market.move.sample.json")) == []


def test_committed_briefing_sample_matches_its_schema():
    assert validate("briefing.generated.v1.schema.json", sample("briefing.generated.sample.json")) == []


def test_committed_high_briefing_sample_matches_its_schema_and_carries_the_second_high_fields():
    high = sample("briefing.generated.high.sample.json")
    assert validate("briefing.generated.v1.schema.json", high) == []
    assert (high["payload"]["todayChangePercent"], high["payload"]["baseKind"]) == (-14.0, "earlierMove")


def test_briefing_name_is_optional_and_an_empty_name_is_rejected():
    named = sample("briefing.generated.sample.json")
    assert named["payload"]["name"]
    assert validate("briefing.generated.v1.schema.json", named) == []

    unnamed = sample("briefing.generated.sample.json")
    del unnamed["payload"]["name"]
    assert validate("briefing.generated.v1.schema.json", unnamed) == []

    unnamed["payload"]["name"] = ""
    assert validate("briefing.generated.v1.schema.json", unnamed) != []


def test_timestamp_without_seconds_is_rejected_proving_format_checks_are_on():
    broken = sample("briefing.generated.sample.json")
    broken["occurredAt"] = "2026-10-20T16:00+09:00"

    assert validate("briefing.generated.v1.schema.json", broken) != []


def test_unknown_fields_are_tolerated_for_forward_compatibility():
    future = sample("market.move.sample.json")
    future["newTopLevelHint"] = "x"
    future["payload"]["venue"] = "future"

    assert validate("market.move.v1.schema.json", future) == []


def test_move_sample_carries_detection_fields_and_older_form_still_valid():
    current = sample("market.move.sample.json")
    assert current["payload"]["detectionType"] == "window"
    assert "moveStartedAt" in current["payload"]
    assert validate("market.move.v1.schema.json", current) == []

    older = sample("market.move.sample.json")
    del older["payload"]["detectionType"]
    del older["payload"]["moveStartedAt"]
    assert validate("market.move.v1.schema.json", older) == []


def test_move_samples_carry_both_levels_and_moves_without_a_level_are_still_valid():
    mid, high = sample("market.move.sample.json"), sample("market.move.high.sample.json")
    assert (mid["payload"]["level"], high["payload"]["level"]) == ("mid", "high")
    assert validate("market.move.v1.schema.json", mid) == [] and validate("market.move.v1.schema.json", high) == []

    # 레벨 칸이 없던 옛 이벤트와 옛 감지 유형 값은 계속 읽는다.
    for old_type in ("window", "prevClose", "prevCloseHigh"):
        older = sample("market.move.sample.json")
        del older["payload"]["level"]
        older["payload"]["detectionType"] = old_type
        assert validate("market.move.v1.schema.json", older) == []

    broken = sample("market.move.sample.json")
    broken["payload"]["level"] = "low"
    assert validate("market.move.v1.schema.json", broken) != []


def test_move_sample_carries_today_change_and_moves_without_it_are_still_read():
    current = sample("market.move.sample.json")
    assert isinstance(current["payload"]["todayChangePercent"], float)
    assert parse_move(json.dumps(current), NOW).today_change_percent == current["payload"]["todayChangePercent"]

    older = sample("market.move.sample.json")
    del older["payload"]["todayChangePercent"]
    assert validate("market.move.v1.schema.json", older) == []
    assert parse_move(json.dumps(older), NOW).today_change_percent is None


@pytest.mark.parametrize("value", ["-2.10", True, [1.0], {"v": 1.0}])
def test_move_with_a_non_numeric_today_change_is_read_without_it(value, caplog):
    # 계약을 어긴 값이지만 선택 칸 하나 때문에 급변동 리포트 전체를 버리지 않는다. 그 칸만 없는 것으로 읽고 경고를 남긴다.
    broken = sample("market.move.sample.json")
    broken["payload"]["todayChangePercent"] = value

    assert validate("market.move.v1.schema.json", broken) != []
    with caplog.at_level("WARNING", logger="briefing.jobs"):
        job = parse_move(json.dumps(broken), NOW)

    assert job.today_change_percent is None
    assert job.job_id == broken["eventId"] and job.symbol == broken["payload"]["symbol"]
    assert any("todayChangePercent" in r.getMessage() for r in caplog.records)


def test_move_with_unknown_detection_type_is_rejected():
    broken = sample("market.move.sample.json")
    broken["payload"]["detectionType"] = "other"

    assert validate("market.move.v1.schema.json", broken) != []


def test_failure_sample_matches_its_schema():
    assert validate("market.snapshot.failed.v1.schema.json", sample("market.snapshot.failed.sample.json")) == []


def test_field_mismatch_failure_with_raw_response_is_accepted():
    mismatch = sample("market.snapshot.failed.sample.json")
    mismatch["payload"]["failureType"] = "FIELD_MISMATCH"
    mismatch["payload"]["exceptionType"] = "FieldMismatch:CHANGE+RATE"
    mismatch["payload"]["responseRaw"] = '{"dataBody":{"price":"99999"}}'

    assert validate("market.snapshot.failed.v1.schema.json", mismatch) == []


def test_failure_with_unknown_failure_type_is_rejected():
    broken = sample("market.snapshot.failed.sample.json")
    broken["payload"]["failureType"] = "SOMETHING_ELSE"

    assert validate("market.snapshot.failed.v1.schema.json", broken) != []


EVIDENCE_CONTRACTS = [
    ("collection.completed.v1.schema.json", "collection.completed.sample.json"),
    ("market.history.requested.v1.schema.json", "market.history.requested.sample.json"),
    ("market.history.responded.v1.schema.json", "market.history.responded.sample.json"),
    ("news.articles.requested.v1.schema.json", "news.articles.requested.sample.json"),
    ("news.articles.responded.v1.schema.json", "news.articles.responded.sample.json"),
    ("market.context.requested.v1.schema.json", "market.context.requested.sample.json"),
    ("market.context.responded.v1.schema.json", "market.context.responded.sample.json"),
    ("news.filings.requested.v1.schema.json", "news.filings.requested.sample.json"),
    ("news.filings.responded.v1.schema.json", "news.filings.responded.sample.json"),
    ("news.research.requested.v1.schema.json", "news.research.requested.sample.json"),
]


@pytest.mark.parametrize("schema_file, sample_file", EVIDENCE_CONTRACTS)
def test_evidence_samples_match_their_schemas(schema_file, sample_file):
    assert validate(schema_file, sample(sample_file)) == []


# 계약에서 선택 칸인 payload 필드. 없어도 유효해야 하므로 "빠지면 거부" 검사에서 뺀다.
OPTIONAL_PAYLOAD_FIELDS = {"market.context.responded.sample.json": {"etf", "name"},
                           # 기사 이벤트 id 목록은 뒤에 더한 칸이라 이전 수집기가 낸 완료에는 없다.
                           "collection.completed.sample.json": {"articleEventIds"}}


@pytest.mark.parametrize("schema_file, sample_file", EVIDENCE_CONTRACTS)
def test_evidence_events_tolerate_unknown_fields(schema_file, sample_file):
    future = sample(sample_file)
    future["newTopLevelHint"] = "x"
    future["payload"]["venue"] = "future"

    assert validate(schema_file, future) == []


@pytest.mark.parametrize("schema_file, sample_file", EVIDENCE_CONTRACTS)
def test_evidence_events_reject_missing_payload_field(schema_file, sample_file):
    for field in sample(sample_file)["payload"]:
        if field in OPTIONAL_PAYLOAD_FIELDS.get(sample_file, set()):
            continue
        broken = sample(sample_file)
        del broken["payload"][field]

        assert validate(schema_file, broken) != [], field


@pytest.mark.parametrize("schema_file, sample_file", EVIDENCE_CONTRACTS)
def test_evidence_events_reject_wrong_event_type(schema_file, sample_file):
    broken = sample(sample_file)
    broken["eventType"] = "market.move"

    assert validate(schema_file, broken) != []


def test_evidence_job_id_is_the_move_event_id():
    move = sample("market.move.sample.json")
    for sample_file in (
        "market.history.requested.sample.json",
        "market.history.responded.sample.json",
        "news.articles.requested.sample.json",
        "news.articles.responded.sample.json",
        "market.context.requested.sample.json",
        "market.context.responded.sample.json",
        "news.filings.requested.sample.json",
        "news.filings.responded.sample.json",
        "news.research.requested.sample.json",
    ):
        assert sample(sample_file)["payload"]["jobId"] == move["eventId"], sample_file
        assert sample(sample_file)["correlationId"] == move["correlationId"], sample_file


def test_collection_completed_rejects_duplicate_or_malformed_incomplete_symbols():
    for bad in (["TEST01", "TEST01"], ["test01"], ["TEST1"], [""]):
        broken = sample("collection.completed.sample.json")
        broken["payload"]["incompleteSymbols"] = bad

        assert validate("collection.completed.v1.schema.json", broken) != [], bad


def test_collection_completed_accepts_empty_and_market_wide_incomplete_symbols():
    for ok in ([], ["*"], ["*", "TEST01"]):
        good = sample("collection.completed.sample.json")
        good["payload"]["incompleteSymbols"] = ok

        assert validate("collection.completed.v1.schema.json", good) == [], ok


def test_collection_completed_rejects_negative_published_count():
    broken = sample("collection.completed.sample.json")
    broken["payload"]["publishedCount"] = -1

    assert validate("collection.completed.v1.schema.json", broken) != []


def test_requests_reject_bad_sequence_symbol_and_limit():
    cases = [
        ("market.history.requested", "seq", 0),
        ("market.history.requested", "symbol", "*"),
        ("market.history.requested", "maxPoints", 0),
        ("news.articles.requested", "seq", 0),
        ("news.articles.requested", "symbol", "*"),
        ("news.articles.requested", "maxArticles", 0),
        ("market.context.requested", "seq", 0),
        ("market.context.requested", "symbol", "*"),
        ("market.context.requested", "maxResponseBytes", 0),
        ("market.context.requested", "maxTickers", 0),
        ("news.filings.requested", "seq", 0),
        ("news.filings.requested", "tickers", []),
        ("news.filings.requested", "tickers", ["TESTA", "TESTA"]),
        ("news.filings.requested", "tickers", ["testa"]),
        ("news.filings.requested", "maxFilings", 0),
        ("news.research.requested", "seq", 0),
        ("news.research.requested", "symbol", "test01"),
        ("news.research.requested", "jobKind", "noon"),
        ("news.research.requested", "queries", []),
        ("news.research.requested", "queries", ["테스트1", "테스트2", "테스트3", "테스트4"]),
        ("news.research.requested", "queries", ["테스트1", "테스트1"]),
        ("news.research.requested", "queries", [""]),
    ]
    for topic, field, value in cases:
        broken = sample(f"{topic}.sample.json")
        broken["payload"][field] = value

        assert validate(f"{topic}.v1.schema.json", broken) != [], (topic, field)


def test_requests_reject_timestamp_without_seconds():
    for topic in ("market.history.requested", "news.articles.requested", "market.context.requested",
                  "news.filings.requested"):
        broken = sample(f"{topic}.sample.json")
        broken["payload"]["since"] = "2026-10-20T15:55+09:00"

        assert validate(f"{topic}.v1.schema.json", broken) != [], topic


def test_responses_accept_zero_results_as_a_received_answer():
    empty_points = sample("market.history.responded.sample.json")
    empty_points["payload"]["points"] = []
    empty_articles = sample("news.articles.responded.sample.json")
    empty_articles["payload"]["articles"] = []

    empty_filings = sample("news.filings.responded.sample.json")
    empty_filings["payload"]["filings"] = []
    no_us_tickers = sample("market.context.responded.sample.json")
    no_us_tickers["payload"]["tickers"] = []
    no_us_tickers["payload"]["closeRates"] = []

    assert validate("market.history.responded.v1.schema.json", empty_points) == []
    assert validate("news.articles.responded.v1.schema.json", empty_articles) == []
    assert validate("news.filings.responded.v1.schema.json", empty_filings) == []
    assert validate("market.context.responded.v1.schema.json", no_us_tickers) == []


def test_responses_reject_malformed_items():
    negative_price = sample("market.history.responded.sample.json")
    negative_price["payload"]["points"][0]["price"] = -1
    no_article_id = sample("news.articles.responded.sample.json")
    del no_article_id["payload"]["articles"][0]["articleId"]
    no_truncated = sample("news.articles.responded.sample.json")
    del no_truncated["payload"]["truncated"]

    assert validate("market.history.responded.v1.schema.json", negative_price) != []
    assert validate("news.articles.responded.v1.schema.json", no_article_id) != []
    assert validate("news.articles.responded.v1.schema.json", no_truncated) != []


def test_briefing_evidence_carries_article_id_and_url_and_older_form_still_valid():
    current = sample("briefing.generated.sample.json")
    assert current["payload"]["evidence"][0]["articleId"]
    assert validate("briefing.generated.v1.schema.json", current) == []

    older = sample("briefing.generated.sample.json")
    for item in older["payload"]["evidence"]:
        del item["articleId"]
        del item["url"]
    assert validate("briefing.generated.v1.schema.json", older) == []


def test_briefing_evidence_rejects_empty_article_id():
    # url의 uri 형식은 검사하지 않는다. jsonschema가 선택 패키지 없이는 uri를 검사하지 못하고
    # contracts.py가 date-time만 직접 등록하기 때문이다(news.collected의 url도 같다).
    broken = sample("briefing.generated.sample.json")
    broken["payload"]["evidence"][0]["articleId"] = ""

    assert validate("briefing.generated.v1.schema.json", broken) != []


def test_history_request_accepts_optional_interval_and_rejects_non_positive():
    with_interval = sample("market.history.requested.sample.json")
    with_interval["payload"]["intervalSeconds"] = 10
    assert validate("market.history.requested.v1.schema.json", with_interval) == []

    for bad in (0, -10, "10"):
        broken = sample("market.history.requested.sample.json")
        broken["payload"]["intervalSeconds"] = bad
        assert validate("market.history.requested.v1.schema.json", broken) != [], bad


def test_briefing_evidence_carries_kind_and_ref_and_older_form_still_valid():
    current = sample("briefing.generated.sample.json")
    assert current["payload"]["evidence"][0]["kind"] == "article"
    assert current["payload"]["evidence"][0]["ref"]
    assert validate("briefing.generated.v1.schema.json", current) == []

    for kind in ("article", "filing", "overseas-close-rate", "exchange-rate-summary", "market-summary",
                 "world-index", "daily-price"):
        other = sample("briefing.generated.sample.json")
        other["payload"]["evidence"][0]["kind"] = kind
        assert validate("briefing.generated.v1.schema.json", other) == [], kind

    older = sample("briefing.generated.sample.json")
    for item in older["payload"]["evidence"]:
        del item["kind"]
        del item["ref"]
    assert validate("briefing.generated.v1.schema.json", older) == []


def test_briefing_evidence_rejects_unknown_kind_and_empty_ref():
    unknown_kind = sample("briefing.generated.sample.json")
    unknown_kind["payload"]["evidence"][0]["kind"] = "rumor"
    empty_ref = sample("briefing.generated.sample.json")
    empty_ref["payload"]["evidence"][0]["ref"] = ""

    assert validate("briefing.generated.v1.schema.json", unknown_kind) != []
    assert validate("briefing.generated.v1.schema.json", empty_ref) != []


def _background(status: str, **fields) -> dict:
    item = {"apiType": "market-summary", "target": None, "status": status}
    item.update(fields)
    return item


def test_context_background_fields_must_match_status():
    fetched = "2026-10-20T15:55:03+09:00"
    good = [
        _background("ok", response="{}", fetchedAt=fetched),
        _background("too-large", fetchedAt=fetched, responseBytes=40000),
        _background("missing"),
    ]
    bad = [
        _background("ok", fetchedAt=fetched),
        _background("ok", response="{}"),
        _background("ok", response="{}", fetchedAt=fetched, responseBytes=1),
        _background("too-large", fetchedAt=fetched),
        _background("too-large", response="{}", fetchedAt=fetched, responseBytes=40000),
        _background("missing", fetchedAt=fetched),
        _background("missing", response="{}"),
        _background("unknown"),
    ]
    for item in good:
        event = sample("market.context.responded.sample.json")
        event["payload"]["background"] = [item]
        assert validate("market.context.responded.v1.schema.json", event) == [], item
    for item in bad:
        event = sample("market.context.responded.sample.json")
        event["payload"]["background"] = [item]
        assert validate("market.context.responded.v1.schema.json", event) != [], item


def test_context_background_target_follows_its_kind():
    cases = [
        ("daily-price", "TEST01", True),
        ("daily-price", None, False),
        ("world-index", "S", True),
        ("world-index", None, False),
        ("exchange-rate-summary", None, True),
        ("exchange-rate-summary", "S", False),
        ("overseas-daily-price", "TESTA", False),
    ]
    for api_type, target, valid in cases:
        event = sample("market.context.responded.sample.json")
        event["payload"]["background"] = [{"apiType": api_type, "target": target, "status": "missing"}]
        errors = validate("market.context.responded.v1.schema.json", event)
        assert (errors == []) is valid, (api_type, target)


def test_context_response_rejects_malformed_tickers_and_close_rates():
    bad_ticker = sample("market.context.responded.sample.json")
    bad_ticker["payload"]["tickers"] = ["testa"]
    no_close_date = sample("market.context.responded.sample.json")
    del no_close_date["payload"]["closeRates"][0]["date"]
    no_truncated = sample("market.context.responded.sample.json")
    del no_truncated["payload"]["truncated"]

    for broken in (bad_ticker, no_close_date, no_truncated):
        assert validate("market.context.responded.v1.schema.json", broken) != []


def test_context_world_index_carries_computed_rates_next_to_the_raw_response():
    world = sample("market.context.responded.sample.json")["payload"]["background"][2]

    assert world["apiType"] == "world-index"
    assert world["response"]
    assert world["indexRates"][0]["rate"] == "2.04"
    # 직전 행이 없는 지수는 키를 남기고 값만 null 이다.
    assert world["indexRates"][1]["rate"] is None
    assert world["indexRates"][1]["prevClose"] is None


def test_context_index_rates_are_optional_and_only_on_world_index_with_data():
    without = sample("market.context.responded.sample.json")
    del without["payload"]["background"][2]["indexRates"]
    on_summary = sample("market.context.responded.sample.json")
    on_summary["payload"]["background"][0]["indexRates"] = []
    on_missing = sample("market.context.responded.sample.json")
    on_missing["payload"]["background"][2] = {
        "apiType": "world-index", "target": "S", "status": "missing", "indexRates": []}
    no_rate_key = sample("market.context.responded.sample.json")
    del no_rate_key["payload"]["background"][2]["indexRates"][0]["rate"]
    numeric_rate = sample("market.context.responded.sample.json")
    numeric_rate["payload"]["background"][2]["indexRates"][0]["rate"] = 2.04

    assert validate("market.context.responded.v1.schema.json", without) == []
    for broken in (on_summary, on_missing, no_rate_key, numeric_rate):
        assert validate("market.context.responded.v1.schema.json", broken) != []


def test_filings_response_carries_metadata_only():
    filing = sample("news.filings.responded.sample.json")["payload"]["filings"][0]
    assert set(filing) == {"accessionNumber", "tickers", "form", "items", "acceptedAt", "url"}

    bad_accession = sample("news.filings.responded.sample.json")
    bad_accession["payload"]["filings"][0]["accessionNumber"] = "1-26-1"
    no_tickers = sample("news.filings.responded.sample.json")
    no_tickers["payload"]["filings"][0]["tickers"] = []

    assert validate("news.filings.responded.v1.schema.json", bad_accession) != []
    assert validate("news.filings.responded.v1.schema.json", no_tickers) != []


def test_new_samples_use_fake_symbols_and_tickers_only():
    for topic in ("market.context.requested", "market.context.responded", "news.filings.requested",
                  "news.filings.responded"):
        payload = sample(f"{topic}.sample.json")["payload"]
        assert payload["symbol"].startswith("TEST"), topic
        tickers = list(payload.get("tickers", []))
        tickers += [t for filing in payload.get("filings", []) for t in filing["tickers"]]
        tickers += [rate["ticker"] for rate in payload.get("closeRates", [])]
        assert all(t.startswith(("TEST", "FAKE")) for t in tickers), topic


RESEARCH_SCHEMA = "news.research.requested.v1.schema.json"
RESEARCH_JOB_ID = "5c2e8a41-7d3f-4b6a-a1c9-0e4f2b8d6a13"


def test_research_sample_uses_fake_symbol_and_queries_only():
    payload = sample("news.research.requested.sample.json")["payload"]

    # 검색어는 LLM이 만들어 보유 종목을 드러낼 수 있으므로 샘플에는 가짜 값만 둔다.
    assert payload["symbol"].startswith("TEST")
    assert payload["queries"] and all("테스트" in query for query in payload["queries"])


def test_research_request_has_no_response_event():
    assert not list(CONTRACTS_DIR.glob("news.research.responded*"))


@pytest.mark.parametrize("job_kind, symbol", [("move", "TEST01"), ("morning", "*"), ("post-close", "*")])
def test_research_request_built_by_the_producer_matches_the_schema(job_kind, symbol):
    at = datetime(2026, 10, 20, 16, 16, 10, tzinfo=KST)
    event = research_request_event(job_id=RESEARCH_JOB_ID, seq=1, job_kind=job_kind, symbol=symbol,
                                   queries=["테스트 재검색어"], correlation_id="move-correlation", now=at)

    assert event.topic == "news.research.requested"
    assert event.key == symbol
    assert validate(RESEARCH_SCHEMA, event.value) == []
    assert event.value["payload"]["jobKind"] == job_kind
    assert event.value["correlationId"] == "move-correlation"


def test_research_request_event_id_is_the_same_for_the_same_job_and_seq():
    at = datetime(2026, 10, 20, 16, 16, 10, tzinfo=KST)

    def build(job_id, seq, now):
        return research_request_event(job_id=job_id, seq=seq, job_kind="move", symbol="TEST01",
                                      queries=["테스트 재검색어"], correlation_id="c", now=now).value["eventId"]

    first = build(RESEARCH_JOB_ID, 1, at)
    assert build(RESEARCH_JOB_ID, 1, at + timedelta(seconds=5)) == first
    assert build(RESEARCH_JOB_ID, 2, at) != first
    assert build("0b8c2d3e-4f50-4a6b-9c7d-1e2f3a4b5c6d", 1, at) != first


def test_research_request_event_rejects_an_unknown_job_kind():
    at = datetime(2026, 10, 20, 16, 16, 10, tzinfo=KST)

    assert set(RESEARCH_JOB_KINDS) == {"move", "morning", "post-close"}
    with pytest.raises(ValueError):
        research_request_event(job_id=RESEARCH_JOB_ID, seq=1, job_kind="noon", symbol="*",
                               queries=["테스트 재검색어"], correlation_id="c", now=at)


@pytest.mark.parametrize("schema_file, sample_file", [
    ("news.collected.v1.schema.json", "news.collected.sample.json"),
    ("collection.completed.v1.schema.json", "collection.completed.sample.json"),
    ("news.articles.requested.v1.schema.json", "news.articles.requested.sample.json"),
])
def test_research_job_id_is_an_optional_uuid_on_existing_events(schema_file, sample_file):
    schema = json.loads((CONTRACTS_DIR / schema_file).read_text(encoding="utf-8"))
    assert "researchJobId" not in schema["properties"]["payload"]["required"]

    older = sample(sample_file)
    assert "researchJobId" not in older["payload"]
    assert validate(schema_file, older) == []

    with_research = sample(sample_file)
    with_research["payload"]["researchJobId"] = RESEARCH_JOB_ID
    assert validate(schema_file, with_research) == []

    with_research["payload"]["researchJobId"] = "not-a-uuid"
    assert validate(schema_file, with_research) != []


def test_context_and_daily_responses_carry_an_optional_etf_info():
    context = sample("market.context.responded.sample.json")
    daily = sample("market.daily.responded.sample.json")
    context_etf = context["payload"]["etf"]
    assert context_etf["members"][0]["rank"] == 1

    # 선택 칸이라 없어도 되고, 모르는 칸(이름·업종·비중)이 빠져도 된다.
    without_context = sample("market.context.responded.sample.json")
    del without_context["payload"]["etf"]
    without_daily = sample("market.daily.responded.sample.json")
    del without_daily["payload"]["etfs"][0]["etf"]
    sparse = sample("market.context.responded.sample.json")
    sparse["payload"]["etf"] = {"members": [{"market": "US", "symbol": "TESTA", "rank": 1}], "membersTruncated": False}

    for valid in (context, without_context, sparse):
        assert validate("market.context.responded.v1.schema.json", valid) == []
    for valid in (daily, without_daily):
        assert validate("market.daily.responded.v1.schema.json", valid) == []


def test_etf_info_rejects_malformed_members():
    cases = []
    for field, value in (("weight", 12.5), ("weight", "-1"), ("rank", 0), ("market", "us"), ("symbol", "testa")):
        broken = sample("market.context.responded.sample.json")
        broken["payload"]["etf"]["members"][0][field] = value
        cases.append(broken)
    no_flag = sample("market.context.responded.sample.json")
    del no_flag["payload"]["etf"]["membersTruncated"]
    cases.append(no_flag)
    no_rank = sample("market.daily.responded.sample.json")
    del no_rank["payload"]["etfs"][0]["etf"]["members"][0]["rank"]

    for broken in cases:
        assert validate("market.context.responded.v1.schema.json", broken) != []
    assert validate("market.daily.responded.v1.schema.json", no_rank) != []
