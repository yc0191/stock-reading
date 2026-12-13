"""데일리 판의 문장 단위 다시 쓰기. DailySentences(재검색 어댑터)가 부르며, 약한 문장을 새 기사로 다시 쓰고 그 시도를 작업 기록에 남긴다.

문장 하나(rewrite_point), 같은 라운드의 여러 문장 한 번에(rewrite_points), 보고서 전체(rewrite_whole)가 있다.
작업 기록 남기기는 셋이 같은 함수를 쓴다.
"""
from __future__ import annotations

from dataclasses import dataclass, replace
from datetime import datetime
from typing import TYPE_CHECKING

from briefing.daily_jobs import GENERATED_BY_LLM, REASON_LLM_REJECTED, STAGE_LLM, _Draft
from briefing.daily_output import DailyOutput, slot_point, with_slot_point
from briefing.daily_report import PointRequest, llm_text, refs_cited_by_others
from briefing.daily_sections import Section, build_sections, missing_items
from briefing.daily_sentences import DailyDraft
from briefing.job_log import EntryType
from briefing.llm import AcceptedAttempt, LlmUsage, usage_record
from briefing.sentence_research import WHOLE_REPORT, RewriteItem
from briefing.sources import Article

if TYPE_CHECKING:
    from briefing.daily_jobs import DailyCore


@dataclass
class DailyRewriter:
    """DailyCore의 글쓴이·설정·작업 기록을 빌려 문장을 다시 쓴다."""

    core: DailyCore

    def rewrite_point(self, draft: DailyDraft, no: int, round: int, articles: tuple[Article, ...],
                      research_articles: tuple[Article, ...], now: datetime) -> DailyDraft | None:
        """근거가 약한 문장 하나(no는 sentence_slots의 번호)만 다시 쓰고 본문을 다시 만든다. 끝내 못 쓰면 None."""
        current = slot_point(draft.draft.output, no)
        rewritten_input, sections = self._with_articles(draft, research_articles)
        result = self.core.writer.rewrite_point(
            rewritten_input, sections, current, no, tuple(a.article_id for a in articles),
            refs_cited_by_others(draft.draft.output, current))
        missing = missing_items(sections)
        for attempt in result.rejected:
            self._rejected(draft, now, missing, attempt.attempt, attempt.error_type, attempt.llm_input,
                           attempt.raw_output, attempt.reason, attempt.usage, no, round)
        if result.point is None:
            return None
        self.core._accepted(draft.job, now, result.accepted, missing, sentence_no=no, round=round)
        output = with_slot_point(draft.draft.output, no, result.point)
        return self._redraft(draft, rewritten_input, sections, output, (no,))

    def rewrite_points(self, draft: DailyDraft, items: tuple[RewriteItem, ...],
                       research_articles: tuple[Article, ...], now: datetime) -> tuple[DailyDraft, frozenset[int]]:
        """같은 라운드의 약한 문장 여럿을 LLM 호출 한 번으로 다시 쓰고, 받아들인 문장만 본문에 반영한다.

        돌려주는 것은 새 본문과 다시 쓰기에 성공한 문장 번호다. 문장마다 작업 기록(sentence_no, round)을 남기고, 한 호출의
        사용량은 그 호출이 남기는 첫 기록에만 담아 합계가 부풀지 않게 한다.
        """
        rewritten_input, sections = self._with_articles(draft, research_articles)
        output = draft.draft.output
        rounds = {i.sentence_no: i.round for i in items}
        requests = []
        for i in items:
            current = slot_point(output, i.sentence_no)
            requests.append(PointRequest(i.sentence_no, current, tuple(a.article_id for a in i.articles),
                                         refs_cited_by_others(output, current)))
        result = self.core.writer.rewrite_points(rewritten_input, sections, tuple(requests))
        missing = missing_items(sections)
        for call in result.calls:
            usage = call.usage
            for rejected in call.rejected:
                self._rejected(draft, now, missing, call.attempt, rejected.error_type, call.llm_input, call.raw_output,
                               rejected.reason, usage, rejected.no,
                               rounds.get(rejected.no) if rejected.no is not None else None)
                usage = None
            for no, _ in call.accepted:
                self.core._accepted(
                    draft.job, now,
                    AcceptedAttempt(call.attempt, call.llm_input, call.raw_output or "", usage, call.article_groups),
                    missing, sentence_no=no, round=rounds[no])
                usage = None
        points = result.points()
        if not points:
            return draft, frozenset()
        for no, point in points.items():
            output = with_slot_point(output, no, point)
        return self._redraft(draft, rewritten_input, sections, output, tuple(points)), frozenset(points)

    def rewrite_whole(self, draft: DailyDraft, round: int, research_articles: tuple[Article, ...],
                      now: datetime) -> DailyDraft | None:
        """근거 부족이던 보고서 전체를 재검색 기사를 더해 다시 쓴다. 끝내 못 쓰면 None(첫 결과를 낸다)."""
        rewritten_input, sections = self._with_articles(draft, research_articles)
        new = self.core._write(draft.job, now, rewritten_input, sections)
        if new.generated_by != GENERATED_BY_LLM:
            return None
        return DailyDraft(draft.job, rewritten_input, sections, replace(new, rewritten=(WHOLE_REPORT,)))

    def _with_articles(self, draft: DailyDraft, research_articles: tuple[Article, ...]):
        rewritten_input = replace(draft.input, research_articles=research_articles)
        return rewritten_input, build_sections(rewritten_input, self.core.settings)

    def _rejected(self, draft: DailyDraft, now: datetime, missing: list[str], attempt: int, error_type: str,
                  llm_input: str, raw_output: str | None, reason: str, usage: LlmUsage | None,
                  no: int | None, round: int | None) -> None:
        """거부된 시도 한 줄. no가 None이면 호출 전체가 거부된 것이다."""
        self.core._detail(draft.job, STAGE_LLM, EntryType.LLM_REJECTED, REASON_LLM_REJECTED, error_type, attempt, now,
                          sentence_no=no, round=round, missingItems=missing,
                          llm={"input": llm_input, "rawOutput": raw_output, "rejectReason": reason,
                               "usage": usage_record(usage)})

    def _redraft(self, draft: DailyDraft, rewritten_input, sections: tuple[Section, ...], output: DailyOutput,
                 rewritten: tuple[int, ...]) -> DailyDraft:
        # 환율·금리 이슈 칸과 아침 판 ETF 예상의 근거도 초안 단계처럼 인용한 번호에 들어간다.
        new = _Draft(llm_text(rewritten_input, sections, output), GENERATED_BY_LLM, output.cited_refs(), False,
                     output.weak_shortfalls(), output, draft.draft.rewritten + rewritten)
        return DailyDraft(draft.job, rewritten_input, sections, new)
