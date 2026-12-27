"""근거가 약한 문장 단위 재검색. Kafka를 모르며 메시지와 시각을 인자로 받아 상태만 움직인다.

흐름: 보고서 LLM이 약하다고 한 문장마다 검색어 LLM을 따로 불러 재검색 요청을 문장마다 별도 재검색 작업 id로 보낸다(동시에 진행) ->
문장마다 기사가 오면 다른 문장이 이미 쓴 기사를 빼고 그 문장만 다시 쓴다(약하지 않은 문장은 그대로) ->
다시 써도 약하면 그 문장만 한 번 더 찾는다(문장당 횟수 상한) -> 진행 중인 재검색이 없어지면 발행한다.
작업 하나의 요청 합계 상한을 넘는 문장은 찾지 않고 '근거 약함'을 남기며, 작업 하나의 전체 시간 상한이 지나면
그때의 본문으로 낸다. 보고서 전체가 근거 부족이면 문장이 없으므로 보고서 전체를 대상으로 한 번 찾아 다시 쓴다.

문장 하나를 찾고 다시 쓰는 흐름은 급변동(MoveSentences)과 데일리 판(daily_jobs)이 같고, 본문을 다루는 부분만 어댑터가 맡는다.
"""
from __future__ import annotations

import logging
import re
import uuid
from dataclasses import dataclass, field, replace
from datetime import datetime
from typing import Any, Mapping, Protocol

from briefing.article_groups import ArticleRow, same_event_groups
from briefing.config import DEFAULT_SETTINGS, CoreSettings
from briefing.final_check import FinalCheck
from briefing.job_log import DiscardJobLog, JobKind, JobLogPort
from briefing.move_job import ReportInput
from briefing.job_step import job_scope
from briefing.ports import RequestPort
from briefing.queries import QueryPort
from briefing.report import Cause, Report
from briefing.report_stage import ReportStage
from briefing.move_evidence import build_llm_input
from briefing.research import (
    NewsResearch,
    QueryWriter,
    ResearchArticles,
    ResearchReason,
    ResearchStep,
    ResearchTarget,
    article_entry,
    ask_queries,
    research_entry,
)
from briefing.sources import Article, etf_info_input
from briefing.trace import correlation_context

log = logging.getLogger("briefing.sentence_research")

# 보고서 전체가 근거 부족일 때의 문장 번호. 문장 번호는 1부터다.
WHOLE_REPORT = 0


@dataclass(frozen=True)
class WeakSentence:
    """보고서 LLM이 근거가 약하다고 한 문장 하나. text는 작업 기록의 before에 남길 사람이 읽는 문장이다."""

    no: int
    text: str
    shortfall: str


class SentenceAdapter(Protocol):
    """본문(draft)을 다루는 쪽. 급변동과 데일리 판이 각자 구현한다. draft는 어댑터만 아는 값이다."""

    def can_research(self, draft: Any) -> bool: ...

    def request_limit(self) -> int | None:
        """작업 하나가 보낼 수 있는 재검색 요청 합계. None이면 CoreSettings.max_research_requests를 쓴다."""

    def weak_sentences(self, draft: Any) -> tuple[WeakSentence, ...]: ...

    def whole_insufficient(self, draft: Any) -> bool: ...

    def query_context(self, draft: Any, sentence: WeakSentence | None) -> Mapping[str, Any]:
        """검색어 LLM 입력. 문장, 부족한 점, ETF 정보, 이미 찾은 기사 제목, 배경 숫자를 담는다."""

    def target(self, draft: Any, research_id: str, sentence_no: int, round: int) -> ResearchTarget: ...

    def correlation_id(self, draft: Any) -> str:
        """작업의 추적 ID. 메시지 처리 밖(전체 시간 상한)에서 찍는 로그 줄에 건다."""

    def rewrite_sentence(self, draft: Any, sentence_no: int, round: int, articles: tuple[Article, ...],
                         research_articles: tuple[Article, ...], now: datetime) -> Any | None:
        """그 문장만 다시 쓴 새 draft. 끝내 못 쓰면 None(원래 draft를 그대로 둔다)."""

    def rewrite_whole(self, draft: Any, round: int, articles: tuple[Article, ...],
                      research_articles: tuple[Article, ...], now: datetime) -> Any | None: ...

    def sentence_text(self, draft: Any, sentence_no: int) -> str | None: ...

    def publish(self, draft: Any, now: datetime, research_count: int) -> None: ...

    def research_article_limit(self) -> int | None:
        """재검색 한 번의 기사 중 다시 쓰기 입력에 붙일 최대 건수. None이면 겹침을 빼지도 자르지도 않고 모두 붙인다."""

    def batches_rewrites(self) -> bool:
        """True이면 같은 라운드의 약한 문장 다시 쓰기를 모아 rewrite_batch로 한 번에 한다. 보고서 전체 다시 쓰기는 따로다."""

    def rewrite_batch(self, draft: Any, items: tuple["RewriteItem", ...], research_articles: tuple[Article, ...],
                      now: datetime) -> tuple[Any, frozenset[int]]:
        """items의 문장들을 한 번에 다시 쓴 새 draft와 다시 쓰기에 성공한 문장 번호. batches_rewrites가 True인 어댑터만 구현한다."""


@dataclass(frozen=True)
class RewriteItem:
    """묶어 다시 쓸 문장 하나. articles는 그 문장의 재검색에서 새로 받은(겹침을 뺀) 기사다."""

    sentence_no: int
    round: int
    articles: tuple[Article, ...]
    target: ResearchTarget


def _drop_same_event(articles: tuple[Article, ...], settings: CoreSettings,
                     attached: tuple[Article, ...] = ()) -> tuple[list[Article], list[Article]]:
    """같은 사건으로 겹치는 뒤 기사를 뺀다. 묶음마다 찾은 순서가 가장 앞인 기사를 남긴다(발행 시각이 가장 이른 기사가 아니다).

    attached는 이미 다시 쓰기 입력에 붙인 기사다. 문장이 그 기사를 인용했을 수 있어 빼지 않고, 같은 사건인 새 기사만 뺀다.
    """
    rows = [ArticleRow({}, a.title, a.published_at) for a in (*attached, *articles)]
    offset = len(attached)
    keep: set[int] = set()
    for g in same_event_groups(rows, settings):
        fresh = [n - offset for n in g if n >= offset]
        if fresh and len(fresh) == len(g):
            keep.add(min(fresh))
    return ([a for n, a in enumerate(articles) if n in keep], [a for n, a in enumerate(articles) if n not in keep])


def _terms(*texts: str | None) -> set[str]:
    """검색어에서 두 글자 이상 낱말을 뽑는다. 문장부호는 없애고 소문자로 맞춘다.

    한글 낱말만 끝 글자 하나(조사일 수 있음)를 떼고, 영문·숫자 낱말은 그대로 둔다.
    """
    words = {w for t in texts if t for w in re.findall(r"[0-9a-z가-힣]+", t.lower())}
    return {w[:-1] if len(w) >= 3 and re.fullmatch(r"[가-힣]+", w) else w for w in words if len(w) >= 2}


def _rank_by_relevance(articles: list[Article], terms: set[str]) -> tuple[list[Article], list[Article]]:
    """낱말과 겹치는 기사를 겹침이 많은 순(같으면 찾은 순서)으로 앞에 두고, 하나도 안 겹치는 기사를 따로 돌려준다.

    겹치는 기사가 하나도 없으면 관련도를 판단할 수 없으므로 거르지 않고 찾은 순서를 그대로 둔다.
    """
    scores = [sum(t in f"{a.title} {a.summary}".lower() for t in terms) for a in articles]
    if not any(scores):
        return list(articles), []
    ranked = sorted(range(len(articles)), key=lambda n: -scores[n])
    return [articles[n] for n in ranked if scores[n]], [articles[n] for n in range(len(articles)) if not scores[n]]


def _query_key(query: str) -> str:
    """같은 검색어인지 볼 때 띄어쓰기 차이는 무시한다."""
    return " ".join(query.split())


def research_job_id(job_id: str, sentence_no: int, round: int) -> str:
    """문장 하나의 한 번 찾기의 재검색 작업 id. 요청 계약이 uuid를 요구하므로 (작업, 문장, 회차)에서 정한다."""
    return str(uuid.uuid5(uuid.NAMESPACE_URL, f"research:{job_id}:{sentence_no}:{round}"))


@dataclass
class _Sentence:
    rounds: int = 0


@dataclass
class _Run:
    job_id: str
    adapter: SentenceAdapter
    draft: Any
    deadline: datetime
    # 보낸 재검색 요청 합계
    requests: int = 0
    sentences: dict[int, _Sentence] = field(default_factory=dict)
    # 찾는 중인 재검색 작업 id -> 문장 번호
    inflight: dict[str, int] = field(default_factory=dict)
    # 문장을 다시 쓰는 데 이미 쓴 기사. 같은 articleId는 다른 문장에 다시 쓰지 않는다.
    used_ids: set[str] = field(default_factory=set)
    research_articles: list[Article] = field(default_factory=list)
    # 이 작업에서 이미 검색한 검색어. 같은 검색어로 다시 찾으면 새 기사 없이 하루 호출 수만 쓴다.
    used_queries: set[str] = field(default_factory=set)
    # 재검색 작업 id -> 그 재검색에 쓴 검색어. 받은 기사를 관련도로 고를 때 쓴다.
    queries_by_id: dict[str, tuple[str, ...]] = field(default_factory=dict)
    # 묶어 다시 쓰는 어댑터에서, 기사는 도착했지만 같은 라운드의 다른 재검색이 끝나기를 기다리는 문장
    pending: list[RewriteItem] = field(default_factory=list)


@dataclass
class SentenceResearch:
    """작업 하나의 약한 문장들을 동시에 찾고 그 문장만 다시 쓰는 흐름. 급변동과 데일리 판이 함께 쓴다."""

    queries: QueryWriter | None
    requests: RequestPort
    # 재검색 기사 조회(뉴스처리기 내부 조회 API)
    api: QueryPort
    job_log: JobLogPort = field(default_factory=DiscardJobLog)
    settings: CoreSettings = DEFAULT_SETTINGS
    research: NewsResearch = field(init=False)
    _adapters: dict[str, SentenceAdapter] = field(default_factory=dict, init=False)
    _runs: dict[str, _Run] = field(default_factory=dict, init=False)

    def __post_init__(self) -> None:
        self.research = NewsResearch(self.requests, self.api, self.job_log, self, self.settings)

    def register(self, job_kind: str, adapter: SentenceAdapter) -> None:
        self._adapters[job_kind] = adapter

    # ---- 시작 ----

    def begin(self, job_kind: str, job_id: str, draft: Any, now: datetime) -> bool:
        """약한 문장(또는 근거 부족)이 있으면 재검색을 시작한다. 시작했으면 True이고 발행은 이 흐름이 맡는다.

        False이면 재검색할 것이 없거나 할 수 없으므로 부르는 쪽이 바로 발행한다.
        """
        adapter = self._adapters[job_kind]
        if self.queries is None or not adapter.can_research(draft):
            return False
        weak = adapter.weak_sentences(draft)
        whole = adapter.whole_insufficient(draft)
        if not weak and not whole:
            log.info("research job=%s researched=False result=not_needed", job_id)
            return False
        run = _Run(job_id, adapter, draft, now + self.settings.research_total_limit)
        self._runs[job_id] = run
        if whole:
            self._search(run, None, now)
        else:
            for sentence in weak:
                self._search(run, sentence, now)
        self._finish_if_idle(run, now)
        return True

    def _search(self, run: _Run, sentence: WeakSentence | None, now: datetime) -> None:
        """문장 하나의 재검색 요청을 보낸다. 상한에 막히면 찾지 않고 그 문장은 근거 약함으로 남는다."""
        no = sentence.no if sentence is not None else WHOLE_REPORT
        state = run.sentences.setdefault(no, _Sentence())
        limit = None
        if state.rounds >= self.settings.research_rounds_per_sentence:
            limit = ResearchReason.SENTENCE_LIMIT
        elif now >= run.deadline:
            limit = ResearchReason.TIME_LIMIT
        elif run.requests >= self._request_limit(run):
            limit = ResearchReason.REQUEST_LIMIT
        if limit is not None:
            self._note(run, no, state.rounds + 1, ResearchStep.LIMIT, limit, now)
            return
        state.rounds += 1
        research_id = research_job_id(run.job_id, no, state.rounds)
        target = run.adapter.target(run.draft, research_id, no, state.rounds)
        context = run.adapter.query_context(run.draft, sentence)
        if run.used_queries:
            # 처음 찾는 입력 모양은 그대로 두고, 앞서 쓴 검색어가 있을 때만 알려 준다.
            context = {**context, "usedQueries": sorted(run.used_queries)}
        asked = ask_queries(self.queries, self.job_log, target, context, now)
        used = {_query_key(u) for u in run.used_queries}
        found = tuple(q for q in asked if _query_key(q) not in used)
        if not found:
            if asked:
                # 검색어 LLM이 낸 검색어가 모두 이미 쓴 것이라 찾지 않는다(못 낸 경우는 ask_queries가 남겼다).
                self._note(run, no, state.rounds, ResearchStep.QUERY, ResearchReason.NO_QUERIES, now)
            return
        run.used_queries.update(found)
        run.queries_by_id[research_id] = found
        if self.research.start(target, found, now):
            run.requests += 1
            run.inflight[research_id] = no

    # ---- 재검색이 끝남 ----

    def on_research_done(self, target: ResearchTarget, result: ResearchArticles | None, now: datetime) -> None:
        """재검색 작업 하나가 끝났다. 받은 기사로 그 문장만 다시 쓰고, 실패했거나 쓸 기사가 없으면 문장을 그대로 둔다."""
        run = self._runs.get(target.parent_job_id)
        if run is None or run.inflight.pop(target.job_id, None) is None:
            return
        if now >= run.deadline:
            self._expire(run, now)
            return
        if result is not None:
            fresh = self._select(run, target, result, now)
            if fresh and run.adapter.batches_rewrites() and target.sentence_no != WHOLE_REPORT:
                run.pending.append(RewriteItem(target.sentence_no, target.round, fresh, target))
            elif fresh:
                self._rewrite(run, target, fresh, now)
        self._flush(run, now)
        self._finish_if_idle(run, now)

    def _select(self, run: _Run, target: ResearchTarget, result: ResearchArticles,
                now: datetime) -> tuple[Article, ...]:
        """받은 기사 중 이 문장의 다시 쓰기에 쓸 기사. 쓸 기사와 뺀 기사(이유 포함)를 작업 기록에 남긴다."""
        fresh = tuple(a for a in result.articles if a.article_id not in run.used_ids)
        used_elsewhere = [a for a in result.articles if a.article_id in run.used_ids]
        dropped = [{**article_entry(a), "reason": "used_by_other_sentence"} for a in used_elsewhere]
        limit = run.adapter.research_article_limit()
        if limit is not None:
            # 다시 쓰기 입력에서만 뺀다. 받은 기사는 뉴스처리기에 원문 그대로 저장되어 있다.
            # 이 재검색 안의 겹침뿐 아니라 이미 붙인 다른 문장의 재검색 기사와 겹치는 것도 뺀다(찾은 순서 첫 기사가 남는다).
            kept, same_event = _drop_same_event(fresh, self.settings, tuple(run.research_articles))
            dropped += [{**article_entry(a), "reason": "same_event"} for a in same_event]
            # 뉴스처리기는 최신순으로 주므로 앞 N건만 자르면 무관한 최신 기사가 남는다. 자르기 전에 검색어와의 관련도로 거른다.
            kept, irrelevant = _rank_by_relevance(kept, _terms(*run.queries_by_id.get(target.job_id, ())))
            dropped += [{**article_entry(a), "reason": "irrelevant"} for a in irrelevant]
            dropped += [{**article_entry(a), "reason": "over_limit"} for a in kept[limit:]]
            fresh = tuple(kept[:limit])
        # 쓸 기사와, 뺀 기사를 이유와 함께 남긴다.
        self.job_log.record(research_entry(
            target, ResearchStep.SELECT, ResearchReason.ARTICLES_SELECTED, now, 1,
            extra={"used": [article_entry(a) for a in fresh], "dropped": dropped}))
        if not fresh:
            self.job_log.record(research_entry(target, ResearchStep.SELECT, ResearchReason.ALL_USED_BY_OTHERS, now, 1))
            return ()
        run.used_ids.update(a.article_id for a in fresh)
        run.research_articles.extend(fresh)
        return fresh

    def _rewrite(self, run: _Run, target: ResearchTarget, fresh: tuple[Article, ...], now: datetime) -> None:
        no = target.sentence_no
        adapter, before = run.adapter, run.adapter.sentence_text(run.draft, no)
        if no == WHOLE_REPORT:
            rewritten = adapter.rewrite_whole(run.draft, target.round, fresh, tuple(run.research_articles), now)
        else:
            rewritten = adapter.rewrite_sentence(run.draft, no, target.round, fresh, tuple(run.research_articles), now)
        if rewritten is None:
            self.job_log.record(research_entry(target, ResearchStep.REWRITE, ResearchReason.REWRITE_FAILED, now, 1))
            return
        run.draft = rewritten
        entry = research_entry(target, ResearchStep.REWRITE, ResearchReason.REWRITTEN, now, 1,
                               extra={"articleRefs": [a.article_id for a in fresh]})
        self.job_log.record(replace(entry, before=before, after=adapter.sentence_text(rewritten, no)))
        if no == WHOLE_REPORT:
            if adapter.whole_insufficient(rewritten):
                log.info("research job=%s rewritten report still has insufficient evidence", run.job_id)
                self.job_log.record(research_entry(
                    target, ResearchStep.REWRITE, ResearchReason.STILL_INSUFFICIENT, now, 1,
                    received=tuple(article_entry(a) for a in fresh)))
            # 보고서 전체를 다시 쓴 결과에 약한 문장이 있으면 그 문장은 이미 한 번 찾은 것으로 보고 이어서 찾는다.
            for sentence in adapter.weak_sentences(rewritten):
                run.sentences[sentence.no] = _Sentence(rounds=1)
                self._search(run, sentence, now)
            return
        again = {w.no: w for w in adapter.weak_sentences(rewritten)}.get(no)
        if again is not None:
            log.info("research job=%s sentence %d is still weak after the rewrite", run.job_id, no)
            self._search(run, again, now)

    def _flush(self, run: _Run, now: datetime) -> None:
        """같은 라운드의 재검색이 모두 도착했으면 기다리던 문장들을 LLM 호출 한 번으로 다시 쓴다.

        문장마다 결과를 따로 기록하고, 다시 써도 약한 문장은 이어서 찾는다. 한 문장만 거부돼도 나머지 문장은 그대로 반영된다.
        """
        if run.inflight or not run.pending:
            return
        items, run.pending = tuple(run.pending), []
        adapter = run.adapter
        before = {i.sentence_no: adapter.sentence_text(run.draft, i.sentence_no) for i in items}
        rewritten, done = adapter.rewrite_batch(run.draft, items, tuple(run.research_articles), now)
        run.draft = rewritten
        for item in items:
            if item.sentence_no not in done:
                self.job_log.record(research_entry(item.target, ResearchStep.REWRITE, ResearchReason.REWRITE_FAILED, now, 1))
                continue
            entry = research_entry(item.target, ResearchStep.REWRITE, ResearchReason.REWRITTEN, now, 1,
                                   extra={"articleRefs": [a.article_id for a in item.articles]})
            self.job_log.record(replace(entry, before=before[item.sentence_no],
                                        after=adapter.sentence_text(rewritten, item.sentence_no)))
        weak = {w.no: w for w in adapter.weak_sentences(rewritten)}
        for item in items:
            again = weak.get(item.sentence_no) if item.sentence_no in done else None
            if again is not None:
                log.info("research job=%s sentence %d is still weak after the rewrite", run.job_id, item.sentence_no)
                self._search(run, again, now)

    # ---- 시간 ----

    def on_stored(self, message: str | bytes, now: datetime) -> bool:
        return self.research.on_stored(message, now)

    def on_tick(self, now: datetime) -> None:
        self.research.on_tick(now)
        for run in list(self._runs.values()):
            if run.job_id in self._runs and now >= run.deadline:
                # 메시지 처리 밖에서 판을 내보내므로 그 작업의 추적 ID를 로그 줄에, 작업 id를 LLM 호출 기록(job_step)에 직접 건다.
                with correlation_context(run.adapter.correlation_id(run.draft)), job_scope(run.job_id):
                    self._expire(run, now)

    def next_deadline(self) -> datetime | None:
        deadlines = [run.deadline for run in self._runs.values()]
        research = self.research.next_deadline()
        if research is not None:
            deadlines.append(research)
        return min(deadlines) if deadlines else None

    def _expire(self, run: _Run, now: datetime) -> None:
        """전체 시간 상한이 지났다. 아직 찾는 중인 문장은 포기하고 그때의 본문으로 낸다."""
        log.warning("research job=%s reached the total time limit with %d search(es) in progress",
                    run.job_id, len(run.inflight))
        for research_id, no in run.inflight.items():
            self.research.cancel(research_id)
            round_no = run.sentences[no].rounds
            self._note(run, no, round_no, ResearchStep.LIMIT, ResearchReason.TIME_LIMIT, now)
        run.inflight.clear()
        # 이미 기사를 받은 문장은 버리지 않고 다시 쓴다(찾는 중이던 문장만 포기한다).
        self._flush(run, now)
        self._finish(run, now)

    # ---- 끝 ----

    def _finish_if_idle(self, run: _Run, now: datetime) -> None:
        if not run.inflight and run.job_id in self._runs:
            self._finish(run, now)

    def _finish(self, run: _Run, now: datetime) -> None:
        self._runs.pop(run.job_id, None)
        run.adapter.publish(run.draft, now, run.requests)

    def _request_limit(self, run: _Run) -> int:
        limit = run.adapter.request_limit()
        return self.settings.max_research_requests if limit is None else limit

    def _note(self, run: _Run, no: int, round: int, step: ResearchStep, reason: ResearchReason,
              now: datetime) -> None:
        target = run.adapter.target(run.draft, research_job_id(run.job_id, no, round), no, round)
        self.job_log.record(research_entry(
            target, step, reason, now, 0,
            extra={"requests": run.requests, "requestLimit": self._request_limit(run),
                   "roundLimit": self.settings.research_rounds_per_sentence,
                   "totalLimitSeconds": int(self.settings.research_total_limit.total_seconds())}))


# ---- 급변동 ----

@dataclass(frozen=True)
class MoveDraft:
    """급변동 본문 한 벌. 다시 쓰면 재검색 기사가 든 입력과 새 보고서로 바뀐다."""

    input: ReportInput
    report: Report
    # 문장 단위 재검색으로 다시 쓴 원인 번호(보고서 전체를 다시 썼으면 WHOLE_REPORT). 마지막 검사가 검토를 부를지 정한다.
    rewritten: tuple[int, ...] = ()


def checked_report(final: FinalCheck | None, draft: MoveDraft, now: datetime) -> Report:
    """발행 직전 마지막 검사를 거친 보고서. 검사가 없거나 LLM이 쓴 본문이 아니면 그대로 낸다."""
    if final is None or draft.report.output is None:
        return draft.report
    return final.run(draft, now).report


def cause_text(cause: Cause) -> str:
    return f"{cause.title}: {cause.detail} {cause.meaning}"


@dataclass
class MoveSentences:
    """급변동 보고서의 원인 하나를 문장 하나로 본다."""

    stage: ReportStage
    settings: CoreSettings = DEFAULT_SETTINGS
    final: FinalCheck | None = None

    def can_research(self, draft: MoveDraft) -> bool:
        return True

    def request_limit(self) -> int | None:
        return None

    def weak_sentences(self, draft: MoveDraft) -> tuple[WeakSentence, ...]:
        output = draft.report.output
        if output is None or output.insufficient_evidence:
            return ()
        return tuple(WeakSentence(n, cause_text(c), c.shortfall)
                     for n, c in enumerate(output.causes, start=1) if c.shortfall)

    def whole_insufficient(self, draft: MoveDraft) -> bool:
        return draft.report.insufficient_evidence

    def query_context(self, draft: MoveDraft, sentence: WeakSentence | None) -> Mapping[str, Any]:
        i = draft.input
        llm = build_llm_input(i, self.settings, group=False)
        context: dict[str, Any] = {
            "symbol": llm["symbol"], "direction": llm["direction"], "changePercent": llm["changePercent"],
            "moveAt": llm["moveAt"],
            "foundArticleTitles": [a.title for a in i.articles + i.research_articles],
            "figures": llm["figures"],
        }
        if i.etf is not None:
            context["etf"] = etf_info_input(i.etf, self.settings.max_etf_members)
        if sentence is not None:
            context["sentence"] = sentence.text
            context["shortfall"] = sentence.shortfall
        return context

    def target(self, draft: MoveDraft, research_id: str, sentence_no: int, round: int) -> ResearchTarget:
        i, s = draft.input, self.settings
        return ResearchTarget(
            job_kind=JobKind.MOVE.value, job_id=research_id, parent_job_id=i.job_id, sentence_no=sentence_no,
            round=round, correlation_id=i.correlation_id, tag=i.symbol, reply_symbol=i.symbol,
            since=i.as_of - s.evidence_window, until=i.as_of + s.delta,
            known_article_ids=frozenset(a.article_id for a in i.articles))

    def correlation_id(self, draft: MoveDraft) -> str:
        return draft.input.correlation_id

    def rewrite_sentence(self, draft: MoveDraft, sentence_no: int, round: int, articles: tuple[Article, ...],
                         research_articles: tuple[Article, ...], now: datetime) -> MoveDraft | None:
        rewritten = replace(draft.input, research_articles=research_articles)
        report = self.stage.rewrite_sentence(rewritten, draft.report, sentence_no, round,
                                             tuple(a.article_id for a in articles))
        return MoveDraft(rewritten, report, draft.rewritten + (sentence_no,)) if report is not None else None

    def rewrite_whole(self, draft: MoveDraft, round: int, articles: tuple[Article, ...],
                      research_articles: tuple[Article, ...], now: datetime) -> MoveDraft | None:
        rewritten = replace(draft.input, research_articles=research_articles)
        # 다시 쓰기가 끝내 실패해도 첫 보고서를 낼 수 있으므로 작업을 실패로 닫지 않는다.
        report = self.stage.write(rewritten, fail_job=False)
        return MoveDraft(rewritten, report, (WHOLE_REPORT,)) if report is not None else None

    def sentence_text(self, draft: MoveDraft, sentence_no: int) -> str | None:
        output = draft.report.output
        if output is None or sentence_no == WHOLE_REPORT or sentence_no > len(output.causes):
            return None
        return cause_text(output.causes[sentence_no - 1])

    def publish(self, draft: MoveDraft, now: datetime, research_count: int) -> None:
        self.stage.publish(draft.input, checked_report(self.final, draft, now), research_count)

    def research_article_limit(self) -> int | None:
        return None

    def batches_rewrites(self) -> bool:
        return False


@dataclass
class ResearchReportStage:
    """BriefingCore의 ReadyPort 구현. 보고서가 근거 약함·근거 부족이면 문장 단위로 재검색하고 그 문장만 다시 쓴다.

    재검색이 없거나 실패하면 첫 보고서를 그대로 낸다. 실패는 새 실패 사유 없이 로그와 작업 기록에만 남긴다.
    """

    stage: ReportStage
    sentences: SentenceResearch
    # 있을 때만 발행 직전 마지막 검사(코드 검사, 필요하면 LLM 검토와 고침)를 한다.
    final: FinalCheck | None = None

    def __post_init__(self) -> None:
        self.sentences.register(JobKind.MOVE.value, MoveSentences(self.stage, self.sentences.settings, self.final))

    def on_ready(self, report_input: ReportInput) -> None:
        report = self.stage.write(report_input)
        if report is None:
            return
        draft = MoveDraft(report_input, report)
        now = self.stage.clock()
        if not self.sentences.begin(JobKind.MOVE.value, report_input.job_id, draft, now):
            self.stage.publish(report_input, checked_report(self.final, draft, now))
