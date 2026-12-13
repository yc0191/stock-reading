"""같은 판의 LLM 호출들이 근거 캐시를 이어 읽는지 SDK 요청 모양으로 본다. 가짜 SDK와 가짜 LLM만 쓴다.

캐시는 지시문·출력 형식·근거 입력이 앞에서부터 같아야 읽힌다. 출력 형식이 호출마다 다르면 어긋나므로, 첫 작성과 문장 다시 쓰기가
같은 출력 형식·같은 지시문 블록·같은 근거 블록으로 나가는지, 마지막 검사의 한 번에 고치기 호출도 같은 모양인지 확인한다.
"""
import types

import pytest

from briefing.daily_prompts import SHARED_SCHEMA_MORNING, SHARED_SCHEMA_POST_CLOSE
from briefing.llm import AnthropicClient
from fake_anthropic import FAKE_KEY, fake_sdk  # noqa: F401 - 픽스처
from test_weak_research_daily import (
    QUERIES, SHORTFALL, DailyFlow, daily_output, in_range, point, queries,
)

from test_weak_research_daily import edition  # noqa: F401 - 픽스처


def sdk_backed(flow, sdk):
    """가짜 LLM의 응답을 그대로 돌려주되, 같은 호출을 실제 클라이언트 모양의 SDK 요청으로도 남긴다."""
    inner, client = flow.report_llm.complete, AnthropicClient(FAKE_KEY, "claude-sonnet-5-5")

    def complete(system, user, schema, addendum=""):
        reply = inner(system, user, schema, addendum)
        client._client.messages.behaviour = lambda _kwargs: types.SimpleNamespace(
            stop_reason="end_turn", content=[types.SimpleNamespace(type="text", text=reply.text)],
            usage=types.SimpleNamespace(cache_creation_input_tokens=0, cache_read_input_tokens=0,
                                        input_tokens=1, output_tokens=1))
        return client.complete(system, user, schema, addendum)

    flow.report_llm.complete = complete
    return client


def test_first_write_and_sentence_rewrite_send_the_same_schema_system_and_evidence_block(edition, fake_sdk):
    flow = DailyFlow(edition, [], [])
    flow.report_llm.outputs = [
        daily_output(point("지수가 오른 가운데 자료가 있습니다.", flow.ref),
                     point("업종 소식이 영향을 줬을 수 있습니다.", flow.ref, SHORTFALL)),
        daily_output(point("다시 찾은 기사가 영향을 줬을 수 있습니다.", "r1")),
    ]
    flow.query_llm.outputs = [queries(*QUERIES)]
    client = sdk_backed(flow, fake_sdk)
    flow.to_first_report()
    flow.complete(flow.rid(2))
    flow.stable([in_range(flow)], flow.rid(2))

    first, rewrite = client._client.messages.requests
    shared = SHARED_SCHEMA_MORNING if edition == "morning" else SHARED_SCHEMA_POST_CLOSE
    assert first["output_config"] == rewrite["output_config"] == {"format": {"type": "json_schema", "schema": shared}}
    assert first["system"] == rewrite["system"]
    assert first["system"][0]["cache_control"] == {"type": "ephemeral"}
    # 근거 블록은 앞이 같고(캐시 표시 포함), 다시 쓰기의 덧붙임은 마지막 블록으로 근거 뒤에 간다.
    first_blocks, rewrite_blocks = first["messages"][0]["content"], rewrite["messages"][0]["content"]
    assert first_blocks[0] == rewrite_blocks[0] and "cache_control" in first_blocks[0]
    assert "다시 쓰기 요청" in rewrite_blocks[-1]["text"] and "cache_control" not in rewrite_blocks[-1]


def test_the_batch_fix_call_sends_the_same_schema_system_and_evidence_block_as_the_first_write(edition, fake_sdk):
    from briefing.daily_final_check import DailyFinalCheck

    flow = DailyFlow(edition, [], [])
    flow.report_llm.outputs = [daily_output(point("지수가 오른 가운데 자료가 있습니다.", flow.ref))]
    client = sdk_backed(flow, fake_sdk)
    seen = []

    class Spy:
        def run(self, draft, now):
            seen.append(draft)
            return types.SimpleNamespace(draft=draft.draft)

    flow.core.final = Spy()
    flow.to_first_report()
    [draft] = seen
    call = DailyFinalCheck(flow.core.writer).batch_fix_call(draft)
    fake_sdk.behaviour = lambda _kwargs: types.SimpleNamespace(
        stop_reason="end_turn", content=[types.SimpleNamespace(type="text", text="{}")],
        usage=types.SimpleNamespace(cache_creation_input_tokens=0, cache_read_input_tokens=0, input_tokens=1, output_tokens=1))
    client.complete(call.system, call.user({"mail": {}, "fixes": []}), call.schema, call.addendum)

    first, fix = client._client.messages.requests[:1] + client._client.messages.requests[-1:]
    assert first["output_config"] == fix["output_config"]
    assert first["system"] == fix["system"]
    first_blocks, fix_blocks = first["messages"][0]["content"], fix["messages"][0]["content"]
    assert first_blocks[0] == fix_blocks[0] and "cache_control" in fix_blocks[0]
    assert "고치기 요청" in fix_blocks[-1]["text"] and "cache_control" not in fix_blocks[-1]


@pytest.mark.parametrize("schema", [SHARED_SCHEMA_MORNING, SHARED_SCHEMA_POST_CLOSE])
def test_the_shared_schema_only_requires_what_every_call_returns(schema):
    # 첫 작성의 칸과 다시 쓰기의 points를 모두 담되, 다시 쓰기가 내지 않는 칸은 필수로 두지 않는다.
    assert schema["required"] == ["insufficientEvidence"]
    item = schema["properties"]["points"]["items"]
    assert set(item["required"]) == {"statement", "refs", "weak", "shortfall"} and "direction" not in item["properties"]


def test_the_batch_rewrite_retry_keeps_the_schema_system_evidence_block_and_text_before_rewrite(edition, fake_sdk):
    from test_weak_research_daily import two_weak

    flow = DailyFlow(edition, [], [])
    flow.report_llm.outputs = [
        two_weak(flow),
        daily_output(point("둘째 문장을 다시 썼습니다.", "r1"), point("지어낸 근거가 영향을 줬을 수 있습니다.", "r9")),
        daily_output(point("셋째 문장을 다시 썼습니다.", "r3")),
    ]
    flow.query_llm.outputs = [queries("검색어 하나"), queries("검색어 둘")]
    client = sdk_backed(flow, fake_sdk)
    flow.to_first_report()
    flow.complete(flow.rid(2))
    flow.complete(flow.rid(3))
    flow.stable_jobs({flow.rid(2): [in_range(flow)], flow.rid(3): [in_range(flow, "r3")]})

    first, batch, retry = client._client.messages.requests
    shared = SHARED_SCHEMA_MORNING if edition == "morning" else SHARED_SCHEMA_POST_CLOSE
    assert first["output_config"] == batch["output_config"] == retry["output_config"] == {
        "format": {"type": "json_schema", "schema": shared}}
    assert first["system"] == batch["system"] == retry["system"]
    batch_blocks, retry_blocks = batch["messages"][0]["content"], retry["messages"][0]["content"]
    # 근거 블록 경계(캐시 표시 위치)와 지시문 블록이 같고, 호출마다 달라지는 것은 맨 끝 rewrite 칸뿐이다.
    assert [b.get("cache_control") for b in batch_blocks] == [b.get("cache_control") for b in retry_blocks]
    at = next(n for n, b in enumerate(retry_blocks) if '"rewrite"' in b["text"])
    assert batch_blocks[:at] == retry_blocks[:at] and '"rewrite"' in batch_blocks[at]["text"]
    assert batch_blocks[at + 1:] == retry_blocks[at + 1:] and "다시 쓰기 요청(여러 문장)" in retry_blocks[-1]["text"]
    assert "cache_control" in retry_blocks[0]
    before = lambda call: "".join(b["text"] for b in call["messages"][0]["content"]).split('"rewrite"')[0]
    assert before(batch) == before(retry) and before(batch) != ""
