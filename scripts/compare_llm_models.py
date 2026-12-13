"""검색어 만들기와 마지막 검토를 두 모델로 돌려 결과를 견준다. 운영 작업 기록(job_log)에 남은 입력을 그대로 다시 보낸다.

사용(브리핑 가상환경의 파이썬으로 실행한다. anthropic과 briefing 코드가 필요하다):
  services/briefing/.venv/bin/python scripts/compare_llm_models.py --job <job_id|브리핑 ID> [--job ...] \\
      --models <기준 모델> <작은 모델> [--steps query,review] [--call]

- --call 이 없으면 어떤 호출을 몇 번 보낼지만 출력하고 LLM을 부르지 않는다(기본). --call 을 주면 호출마다 비용이 든다.
- 작업 기록은 읽기만 한다. 연결 환경변수는 scripts/job_history.py 와 같다(JOB_HISTORY_DB_URL/USER/PASSWORD).
- --call 일 때만 ANTHROPIC_API_KEY 를 환경변수에서 읽는다(메모리에만 두고 출력하지 않는다).
- 견주는 것: 검색어는 모델별 검색어 목록과 기록된 운영 검색어와의 겹침, 검토는 모델별로 고른 문장 번호와 기록된 운영 검토와의
  일치, 그리고 모델별 형식·검증 실패 수와 토큰 사용량(새 입력 / 캐시 쓰기·읽기 / 출력).

출력에는 검색어와 문장이 들어 있으므로 화면 로그나 공개 문서에 붙여 넣지 않는다.
"""
from __future__ import annotations

import argparse
import json
import os
import sys
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable, Mapping, Sequence

sys.path.insert(0, str(Path(__file__).resolve().parent))
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "services" / "briefing" / "src"))

STEP_QUERY, STEP_REVIEW = "query", "review"
STEPS = (STEP_QUERY, STEP_REVIEW)
USAGE_KEYS = ("input", "cacheWrite", "cacheRead", "output")


@dataclass(frozen=True)
class Call:
    """작업 기록에서 뽑은 LLM 호출 하나. 기록된 운영 응답도 함께 가진다."""

    job_id: str
    step: str
    sentence_no: int | None
    round: int | None
    user: str
    recorded: str | None


@dataclass
class Outcome:
    """한 호출을 한 모델에 보낸 결과. value는 검증을 통과한 값(검색어 튜플 또는 문장 번호 튜플)이고 실패하면 None이다."""

    value: tuple | None = None
    error: str | None = None
    usage: dict[str, int] = field(default_factory=dict)


def extract_calls(job_id: str, entries: Sequence[Mapping[str, Any]], steps: Sequence[str] = STEPS) -> list[Call]:
    """받아들여진 검색어 호출(query-written)과 받아들여진 검토 호출(final-check/reviewed)을 뽑는다."""
    calls: list[Call] = []
    for entry in entries:
        data = entry.get("data") or {}
        if STEP_QUERY in steps and entry.get("entry_type") == "query-written":
            llm = data.get("llm") or {}
            if llm.get("input"):
                calls.append(Call(job_id, STEP_QUERY, entry.get("sentence_no"), entry.get("round"), llm["input"],
                                  llm.get("rawOutput")))
        elif STEP_REVIEW in steps and entry.get("entry_type") == "final-check" and entry.get("reason") == "reviewed":
            if data.get("llmInput"):
                calls.append(Call(job_id, STEP_REVIEW, None, entry.get("round"), data["llmInput"], data.get("llmResponse")))
    return calls


def fixable_numbers(review_input: str) -> frozenset[int]:
    """검토 입력에서 고칠 수 있는 문장 번호. 서비스가 검토 응답을 검증할 때 쓰는 목록과 같다."""
    sentences = json.loads(review_input).get("sentences", [])
    return frozenset(s["no"] for s in sentences if s.get("fixable"))


def parse_recorded(call: Call) -> tuple | None:
    """기록된 운영 응답을 같은 검증으로 읽는다. 읽을 수 없으면 None."""
    if call.recorded is None:
        return None
    return parse_reply(call, call.recorded).value


def parse_reply(call: Call, text: str) -> Outcome:
    from briefing.config import DEFAULT_SETTINGS
    from briefing.final_check import parse_review
    from briefing.research import InvalidQueries, parse_queries
    from briefing.llm_output import InvalidLlmOutput

    try:
        if call.step == STEP_QUERY:
            return Outcome(parse_queries(text, DEFAULT_SETTINGS.max_research_queries))
        return Outcome(tuple(p.sentence_no for p in parse_review(text, fixable_numbers(call.user))))
    except (InvalidQueries, InvalidLlmOutput) as error:
        return Outcome(error=f"{type(error).__name__}: {error}")


def run_call(client: Any, call: Call) -> Outcome:
    """기록된 입력을 client로 한 번 보낸다. 서비스의 지시문·출력 형식을 그대로 쓴다. 시도는 다시 하지 않는다."""
    from briefing.config import DEFAULT_SETTINGS
    from briefing.final_check import REVIEW_SCHEMA, REVIEW_SYSTEM_PROMPT
    from briefing.llm import LlmCallError, usage_record
    from briefing.research import QUERY_SYSTEM_PROMPT, query_output_schema

    maximum = DEFAULT_SETTINGS.max_research_queries
    if call.step == STEP_QUERY:
        system, schema = QUERY_SYSTEM_PROMPT.format(max_queries=maximum), query_output_schema(maximum)
    else:
        system, schema = REVIEW_SYSTEM_PROMPT, REVIEW_SCHEMA
    try:
        reply = client.complete(system, call.user, schema)
    except LlmCallError as error:
        return Outcome(error=f"LlmCallError: {error}", usage=usage_record(getattr(error, "usage", None)) or {})
    outcome = parse_reply(call, reply.text)
    outcome.usage = usage_record(reply.usage) or {}
    return outcome


def _same(a: tuple | None, b: tuple | None) -> bool:
    return a is not None and b is not None and set(a) == set(b)


def summarize(calls: Sequence[Call], results: Mapping[str, Sequence[Outcome]]) -> list[str]:
    """모델별 요약 줄. results[모델][i]는 calls[i]의 결과다."""
    lines: list[str] = []
    for step in STEPS:
        idx = [i for i, c in enumerate(calls) if c.step == step]
        if not idx:
            continue
        lines.append(f"[{step}] 호출 {len(idx)}건")
        for model, outcomes in results.items():
            mine = [outcomes[i] for i in idx]
            failed = sum(1 for o in mine if o.value is None)
            same = sum(1 for i in idx if _same(outcomes[i].value, parse_recorded(calls[i])))
            total = {k: sum(o.usage.get(k, 0) for o in mine) for k in USAGE_KEYS}
            usage = " / ".join(f"{k} {total[k]}" for k in USAGE_KEYS)
            lines.append(f"  {model}: 검증 실패 {failed}건, 운영 기록과 같은 결과 {same}건, 사용량 {usage}")
        names = list(results)
        if len(names) == 2:
            a, b = names
            agree = sum(1 for i in idx if _same(results[a][i].value, results[b][i].value))
            lines.append(f"  {a} 대 {b}: 같은 결과 {agree}/{len(idx)}건")
    return lines


def detail(calls: Sequence[Call], results: Mapping[str, Sequence[Outcome]]) -> list[str]:
    lines: list[str] = []
    for i, call in enumerate(calls):
        where = f"{call.job_id} {call.step}" + (f" 문장 {call.sentence_no}" if call.sentence_no else "") + \
            (f" 회차 {call.round}" if call.round else "")
        lines.append(where)
        lines.append(f"    운영 기록: {parse_recorded(call)}")
        for model, outcomes in results.items():
            o = outcomes[i]
            lines.append(f"    {model}: {o.value if o.error is None else '실패 ' + str(o.error)}")
    return lines


def run(argv: Sequence[str], env: Mapping[str, str], out: Callable[[str], None] = print,
        load: Callable[[str], list[dict[str, Any]]] | None = None, client_factory: Callable[[str, str], Any] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--job", action="append", required=True, help="job_id 또는 브리핑 ID(여러 번 줄 수 있음)")
    parser.add_argument("--models", nargs=2, metavar=("BASE", "SMALL"), required=True)
    parser.add_argument("--steps", default=",".join(STEPS), help="query,review 중 쉼표로")
    parser.add_argument("--call", action="store_true", help="실제로 LLM을 부른다(비용). 없으면 계획만 출력")
    parser.add_argument("--detail", action="store_true", help="호출마다 모델별 결과를 출력")
    args = parser.parse_args(list(argv))
    steps = [s for s in args.steps.split(",") if s]
    if not steps or any(s not in STEPS for s in steps):
        parser.error("--steps 는 query, review 중에서 고릅니다")
    if args.models[0] == args.models[1]:
        parser.error("--models 두 값이 같습니다")

    calls: list[Call] = []
    for key in args.job:
        if load is not None:
            entries, job_id = load(key), key
        else:
            import job_history
            conn = job_history.connect(env)
            try:
                run_row, entries = job_history.load_history(conn, key)
            except job_history.NotFound:
                out(f"작업을 찾지 못했습니다: {key}")
                return 1
            finally:
                conn.close()
            job_id = run_row["job_id"]
        calls.extend(extract_calls(job_id, entries, steps))
    counts = {s: sum(1 for c in calls if c.step == s) for s in steps}
    out(f"뽑은 호출: {counts}, 모델: {args.models[0]}, {args.models[1]}")
    if not calls:
        out("견줄 호출이 없습니다")
        return 1
    if not args.call:
        out(f"계획만 출력했습니다. 모델마다 {len(calls)}번, 모두 {len(calls) * 2}번 부릅니다. --call 을 주면 실제로 부릅니다.")
        return 0

    from briefing.llm import API_KEY_ENV, KEY_PLACEHOLDERS, AnthropicClient
    key = env.get(API_KEY_ENV, "").strip()
    if key in KEY_PLACEHOLDERS:
        out(f"{API_KEY_ENV} 가 없습니다")
        return 1
    make = client_factory or AnthropicClient
    results = {m: [run_call(make(key, m), c) for c in calls] for m in args.models}
    for line in summarize(calls, results):
        out(line)
    if args.detail:
        for line in detail(calls, results):
            out(line)
    return 0


if __name__ == "__main__":
    sys.exit(run(sys.argv[1:], os.environ))
