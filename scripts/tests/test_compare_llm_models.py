"""compare_llm_models.py(검색어·검토 두 모델 비교)를 가짜 기록과 가짜 클라이언트로 확인한다. 실제 DB·LLM을 부르지 않는다."""
import json

import pytest

import compare_llm_models as cm
from briefing.llm import LlmCallError, LlmReply, LlmUsage

REVIEW_INPUT = json.dumps({"sentences": [{"no": 1, "fixable": True}, {"no": 2, "fixable": False}, {"no": 3, "fixable": True}]})
QUERY_INPUT = json.dumps({"sentence": "문장"}, ensure_ascii=False)


def entries():
    return [
        {"entry_type": "query-written", "reason": "query_accepted", "sentence_no": 4, "round": 1,
         "data": {"llm": {"input": QUERY_INPUT, "rawOutput": json.dumps({"queries": ["반도체 수출"]}, ensure_ascii=False)}}},
        {"entry_type": "query-written", "reason": "x", "data": {}},
        {"entry_type": "final-check", "reason": "reviewed", "round": 1,
         "data": {"llmInput": REVIEW_INPUT, "llmResponse": json.dumps({"problems": [{"sentenceNo": 1, "reason": "어긋남"}]}, ensure_ascii=False)}},
        {"entry_type": "final-check", "reason": "code-checked", "data": {"llmInput": "x"}},
    ]


class Client:
    def __init__(self, model, replies):
        self.model, self.replies = model, list(replies)

    def complete(self, system, user, schema, addendum=""):
        reply = self.replies.pop(0)
        if isinstance(reply, Exception):
            raise reply
        return LlmReply(reply, LlmUsage(1, 2, 3, 4))


def test_extract_calls_takes_only_accepted_query_and_review_entries():
    calls = cm.extract_calls("j1", entries())
    assert [(c.step, c.sentence_no) for c in calls] == [("query", 4), ("review", None)]
    assert [c.step for c in cm.extract_calls("j1", entries(), ["review"])] == ["review"]


def test_fixable_numbers_leaves_out_fixed_sentences():
    assert cm.fixable_numbers(REVIEW_INPUT) == frozenset({1, 3})


def test_recorded_answers_use_the_service_validation():
    q, r = cm.extract_calls("j1", entries())
    assert cm.parse_recorded(q) == ("반도체 수출",) and cm.parse_recorded(r) == (1,)
    bad = cm.Call("j1", "review", None, 1, REVIEW_INPUT, json.dumps({"problems": [{"sentenceNo": 2, "reason": "x"}]}))
    assert cm.parse_recorded(bad) is None  # 고칠 수 없는 번호는 서비스처럼 거부한다


def replies(small_review):
    return {"base": [json.dumps({"queries": ["반도체 수출"]}, ensure_ascii=False),
                     json.dumps({"problems": [{"sentenceNo": 1, "reason": "어긋남"}]}, ensure_ascii=False)],
            "small": [json.dumps({"queries": ["반도체"]}, ensure_ascii=False), small_review]}


def run(argv, replies_by_model, env=None):
    out = []
    clients = {}

    def factory(key, model):
        clients[model] = Client(model, replies_by_model[model])
        return clients[model]

    code = cm.run(["--job", "j1", "--models", "base", "small", *argv], env if env is not None else {"ANTHROPIC_API_KEY": "k"},
                  out.append, load=lambda key: entries(), client_factory=factory)
    return code, "\n".join(out)


def test_without_call_flag_it_only_prints_the_plan():
    code, text = run([], {})
    assert code == 0 and "계획만 출력" in text and "query" in text


def test_call_compares_models_and_counts_failures():
    code, text = run(["--call"], replies("{broken"))
    assert code == 0
    assert "small: 검증 실패 1건" in text  # 검토 응답이 깨졌다
    assert "base: 검증 실패 0건, 운영 기록과 같은 결과 1건" in text
    assert "사용량 input 3 / cacheWrite 1 / cacheRead 2 / output 4" in text


def test_call_failure_is_counted_not_raised():
    code, text = run(["--call"], replies(LlmCallError("LLM call failed: APIConnectionError")))
    assert code == 0 and "small: 검증 실패 1건" in text


def test_call_needs_a_key_and_two_different_models():
    assert run(["--call"], {}, env={})[0] == 1
    with pytest.raises(SystemExit):
        cm.run(["--job", "j", "--models", "a", "a"], {}, lambda s: None, load=lambda k: [])
