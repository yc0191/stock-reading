"""데일리 판 HTML 본문(인라인 스타일만). Kafka를 모르며 글자판과 같은 값을 인자로 받는다.

아침 판 순서는 글자판과 같다: 제목 → 밤사이 이슈 → 환율·금리 → 그 밖의 이슈 → 내 ETF(개장 흐름과 예상) → 근거 약함 모음 → 면책 →
근거 목록(작게). Claude 본문이 없으면 제목 → 항목별 숫자 → 환율 이슈 → 금리 이슈 → 면책이다.
마감 후 판도 글자판과 같은 순서다: 제목 → 결론 → 요약 2줄 → 눈에 띄는 점 → 환율 이슈 → 금리 이슈 → 차트 → 보유/관심별 ETF 줄(이유, ↳ 구성 종목 줄) →
아침 예상 대조 → 그날 급변동 → 면책 → 서버 상태(작게, '주의'가 있을 때만 그 줄이 주황) → 출처(작게, 기사·공시는 원문 링크). 발송기는 html 칸을 받은 그대로 보내므로 이벤트 값
(ETF 이름, LLM 문장, 근거 설명, 서버 상태 줄)은 모두 여기서 이스케이프한다.
"""
from __future__ import annotations

import re
from dataclasses import dataclass
from html import escape
from urllib.parse import urlparse

from briefing.daily_chart import CHART_ALT
from briefing.daily_sections import DAILY_DISCLAIMER, DAILY_INSUFFICIENT, ITEM_RESEARCH, MINUS, DailyInput, Section
from briefing.daily_output import DailyOutput
from briefing.daily_report import conclusion, headline, section_title
from briefing.daily_morning import (
    PREV_MOVES_TITLE,
    FX_RATE_TITLE,
    KR_PREV_TITLE,
    NO_OVERNIGHT,
    OTHERS_TITLE,
    OUTLOOK_NOTE,
    OUTLOOK_TITLE,
    OVERNIGHT_TITLE,
    WEAK_MARK,
    WEAK_TITLE,
    MorningView,
    issue_label,
    morning_view,
)
from briefing.daily_post_close import MOVES_TITLE, REVIEW_TITLE, PostCloseView, post_close_view, source_plain
from briefing.events import EDITION_POST_CLOSE
from briefing.llm_output import WEAK_NOTE_PREFIX

# 메일 앱은 <style>을 지우는 곳이 있어 모든 스타일을 요소에 인라인으로 둔다.
FONT_STACK = "'Noto Sans KR','Apple SD Gothic Neo','Malgun Gothic','맑은 고딕',sans-serif"
UP_COLOR = "#d32f2f"
DOWN_COLOR = "#1565c0"
FLAT_COLOR = "#757575"
TEXT_COLOR = "#212121"
MUTED_COLOR = "#9e9e9e"
ATTENTION_COLOR = "#e65100"

NO_CHART_TOO_LARGE = "차트 없음(크기 초과)"
NO_STATUS_ATTENTION = "없음"
ATTENTION_MARK = "주의:"

BODY_STYLE = (f"margin:0;padding:16px;background:#ffffff;color:{TEXT_COLOR};font-family:{FONT_STACK};"
              "font-size:15px;line-height:1.6")
WRAP_STYLE = "max-width:640px;margin:0 auto"
TITLE_STYLE = "margin:0 0 4px;font-size:20px;font-weight:700;line-height:1.4"
RANGE_STYLE = f"margin:0 0 14px;font-size:13px;color:{FLAT_COLOR}"
CONCLUSION_STYLE = "margin:0 0 14px;font-size:16px;font-weight:700"
HEADING_STYLE = "margin:20px 0 6px;font-size:16px;font-weight:700"
GROUP_STYLE = "margin:10px 0 2px;font-size:14px;font-weight:700"
LIST_STYLE = "margin:0;padding-left:20px"
ITEM_STYLE = "margin:2px 0"
NOTE_STYLE = f"margin:2px 0 6px;font-size:13px;color:{FLAT_COLOR}"
SMALL_STYLE = f"margin:2px 0;font-size:12px;color:{MUTED_COLOR}"
DISCLAIMER_STYLE = f"margin:18px 0 6px;font-size:12px;color:{MUTED_COLOR}"
STATUS_BOX_STYLE = "margin:6px 0 0"
IMAGE_STYLE = "display:block;max-width:100%;height:auto;margin:0 0 6px;border:0"

# %p·%포인트(퍼센트포인트 차이값)는 등락률이 아니라 색을 칠하지 않는다. 한 덩어리로 맞춰 두고 칠할 때 건너뛴다.
# 부호 없는 %("3%대 하락", "연 3.642%")는 방향을 알 수 없어 칠하지 않는다. 등락률은 코드와 LLM 모두 부호를 붙여 쓴다.
# 부호 앞이 숫자면 범위 표기(10-5%)라 칠하지 않고, 글자면("코스피+1.2%") 칠한다.
RATE = re.compile(r"(?<![\d.])([+\-−]\d+(?:\.\d+)?)%(p|포인트)?")


@dataclass(frozen=True)
class ChartSlot:
    """마감 후 판의 차트 자리. content_id가 있으면 그림, oversized면 크기 초과로 뺀 자리다. no_data는 그림에 없는 ETF."""

    content_id: str | None = None
    oversized: bool = False
    no_data: tuple[str, ...] = ()
    alt: str = CHART_ALT


def _rate_spans(escaped: str) -> str:
    """이스케이프한 글 안의 부호 붙은 등락률(+2.1%, -1.5%, −0.3%)에 오름·내림 색을 칠한다."""

    def paint(match: re.Match[str]) -> str:
        if match.group(2):
            return match.group(0)
        sign = -1 if match.group(1)[0] in "-" + MINUS else 1
        value = sign * float(match.group(1).lstrip("+-" + MINUS))
        color = UP_COLOR if value > 0 else DOWN_COLOR if value < 0 else FLAT_COLOR
        return f'<span style="color:{color};font-weight:700">{match.group(0)}</span>'

    return RATE.sub(paint, escaped)


def _p(style: str, inner: str) -> str:
    return f'<p style="{style}">{inner}</p>'


def _list(lines: tuple[str, ...]) -> str:
    items = "".join(f'<li style="{ITEM_STYLE}">{_rate_spans(escape(line))}</li>' for line in lines)
    return f'<ul style="{LIST_STYLE}">{items}</ul>'


def _section(s: Section) -> str:
    parts = [_p(HEADING_STYLE, f"■ {escape(section_title(s))}")]
    if s.groups:
        grouped = {line for _, members in s.groups for line in members}
        for title, members in s.groups:
            parts.append(_p(GROUP_STYLE, escape(title)))
            parts.append(_list(members))
        extra = tuple(line for line in s.lines if line not in grouped)
        if extra:
            parts.append(_list(extra))
    else:
        parts.append(_list(s.lines))
    return "".join(parts)


def _chart(slot: ChartSlot) -> str:
    parts = []
    if slot.content_id is not None:
        parts.append(f'<img src="cid:{escape(slot.content_id)}" alt="{escape(slot.alt)}" style="{IMAGE_STYLE}">')
    elif slot.oversized:
        parts.append(_p(NOTE_STYLE, NO_CHART_TOO_LARGE))
    if slot.no_data and (slot.content_id is not None or slot.oversized):
        parts.append(_p(SMALL_STYLE, "등락 자료 없음(차트에서 뺌): " + escape(", ".join(slot.no_data))))
    return "".join(parts)


def _cite(numbers: tuple[int, ...], label: str = "출처") -> str:
    return escape(f"[{label} {', '.join(str(n) for n in numbers)}]")


def _weak(shortfall: str | None) -> str:
    return _p(NOTE_STYLE, escape(f"{WEAK_NOTE_PREFIX}{shortfall}")) if shortfall else ""


def _link(url: str | None) -> str:
    """원문 링크. 기사·공시 주소는 받은 값이라 http(s)만 링크로 만든다."""
    if not url or urlparse(url).scheme not in ("http", "https"):
        return ""
    return f' <a href="{escape(url)}" style="color:{MUTED_COLOR}">원문</a>'


def _post_close_summary(v: PostCloseView) -> list[str]:
    parts = []
    if v.has_output:
        parts.append(_p(HEADING_STYLE, "요약"))
        if v.insufficient:
            parts.append(_p(ITEM_STYLE, escape(DAILY_INSUFFICIENT)))
        if v.summary:
            items = "".join(f'<li style="{ITEM_STYLE}">{_rate_spans(escape(line))}</li>' for line in v.summary)
            parts.append(f'<ul style="{LIST_STYLE}">{items}</ul>')
    if v.notables:
        parts.append(_p(HEADING_STYLE, "눈에 띄는 점"))
        items = "".join(f'<li style="{ITEM_STYLE}">{_rate_spans(escape(statement))} {_cite(nums)}{_weak(shortfall)}</li>'
                        for statement, nums, shortfall in v.notables)
        parts.append(f'<ul style="{LIST_STYLE}">{items}</ul>')
    return parts


def _post_close_issues(v: PostCloseView, label: str = "출처") -> list[str]:
    parts = []
    for issue in v.issues:
        cite = f" {_cite(issue.numbers, label)}" if issue.numbers else ""
        parts.append(_p(HEADING_STYLE, escape(issue.title)))
        parts.append(f'<ul style="{LIST_STYLE}"><li style="{ITEM_STYLE}">'
                     f'{_rate_spans(escape(issue.statement))}{cite}{_weak(issue.shortfall)}</li></ul>')
    return parts


def _post_close_etfs(v: PostCloseView) -> str:
    parts = [_p(HEADING_STYLE, f"■ {escape(v.etf_title)}")]
    for title, rows in v.groups:
        if title:
            parts.append(_p(GROUP_STYLE, escape(title)))
        items = []
        for row in rows:
            inner = _rate_spans(escape(row.line))
            if row.reason is not None:
                cite = f" {_cite(row.numbers)}" if row.numbers else ""
                inner += _p(NOTE_STYLE, f"이유: {_rate_spans(escape(row.reason))}{cite}") + _weak(row.shortfall)
            inner += "".join(_p(SMALL_STYLE, _rate_spans(escape(m))) for m in row.members)
            items.append(f'<li style="{ITEM_STYLE}">{inner}</li>')
        parts.append(f'<ul style="{LIST_STYLE}">{"".join(items)}</ul>')
    if v.extra:
        parts.append(_list(v.extra))
    return "".join(parts)


def _post_close_review(v: PostCloseView) -> str:
    """아침 예상 대조와 그날 급변동 칸. 값이 없는 칸은 만들지 않는다."""
    parts = []
    if v.reviews or v.review_note:
        parts.append(_p(HEADING_STYLE, f"■ {escape(REVIEW_TITLE)}"))
        items = []
        for row in v.reviews:
            inner = _rate_spans(escape(row.line))
            if row.reason is not None:
                cite = f" {_cite(row.numbers)}" if row.numbers else ""
                inner += _p(NOTE_STYLE, f"이유: {_rate_spans(escape(row.reason))}{cite}") + _weak(row.shortfall)
            items.append(f'<li style="{ITEM_STYLE}">{inner}</li>')
        if v.review_tally:
            items.append(f'<li style="{ITEM_STYLE}">{escape(v.review_tally)}</li>')
        if v.review_note:
            items.append(f'<li style="{ITEM_STYLE}">{escape(v.review_note)}</li>')
        parts.append(f'<ul style="{LIST_STYLE}">{"".join(items)}</ul>')
    if v.moves is not None:
        parts.append(_p(HEADING_STYLE, f"■ {escape(MOVES_TITLE)}"))
        parts.append(_list(v.moves))
    return "".join(parts)


def _post_close_sources(v: PostCloseView) -> str:
    if not v.sources:
        return ""
    rows = "".join(f'<li style="{SMALL_STYLE}">{escape(entry.kind)} · {escape(source_plain(entry))}{_link(entry.url)}</li>'
                   for _, entry in v.sources)
    return _p(SMALL_STYLE, "출처:") + f'<ol style="{LIST_STYLE};font-size:12px;color:{MUTED_COLOR}">{rows}</ol>'


def _status(status_text: str) -> str:
    lines = []
    for raw in status_text.split("\n"):
        line = raw.removeprefix("- ").strip()
        if not line:
            continue
        color = MUTED_COLOR
        # '주의'가 '없음'이 아닐 때만 그 줄을 주황으로 칠한다.
        if line.startswith(ATTENTION_MARK) and line.removeprefix(ATTENTION_MARK).strip() != NO_STATUS_ATTENTION:
            color = ATTENTION_COLOR
        lines.append(_p(f"margin:2px 0;font-size:12px;color:{color}", escape(line)))
    return f'<div style="{STATUS_BOX_STYLE}">{"".join(lines)}</div>'


def _weak_mark(shortfall: str | None) -> str:
    return f' <span style="font-size:13px;color:{FLAT_COLOR}">{escape(WEAK_MARK)}</span>' if shortfall else ""


def _sentence(text: str, numbers: tuple[int, ...], shortfall: str | None) -> str:
    cite = f" {_cite(numbers, '근거')}" if numbers else ""
    return f"{_rate_spans(escape(text))}{cite}{_weak_mark(shortfall)}"


def _outlook_item(row) -> str:
    cite = f" {_cite(row.numbers, '근거')}" if row.numbers else ""
    reason = _p(NOTE_STYLE, f"{escape(row.reason)}{cite}")
    return f'<li style="{ITEM_STYLE}">{_rate_spans(escape(row.line))}{_weak_mark(row.shortfall)}{reason}</li>'


def _items(rows: list[str], tag: str = "ul") -> str:
    items = "".join(f'<li style="{ITEM_STYLE}">{row}</li>' for row in rows)
    return f'<{tag} style="{LIST_STYLE}">{items}</{tag}>'


def _morning_body(v: MorningView, charts: tuple[ChartSlot, ...] = ()) -> list[str]:
    """전 거래일 한국 증시·밤사이 이슈·환율·금리·그 밖의 이슈·ETF 예상·근거 약함 모음 HTML. Claude 본문이 있을 때만 부른다."""
    overnight = (_items([_sentence(s.statement, s.numbers, s.shortfall) for s in v.points], "ol") if v.points
                 else _p(ITEM_STYLE, escape(NO_OVERNIGHT)))
    kr_prev = [_p(ITEM_STYLE, _rate_spans(escape(v.kr_prev_line)))]
    if v.kr_prev is not None:
        kr_prev.append(_p(ITEM_STYLE, _sentence(v.kr_prev.statement, v.kr_prev.numbers, v.kr_prev.shortfall)))
    parts = [_p(HEADING_STYLE, f"■ {escape(KR_PREV_TITLE)}"), *kr_prev,
             _p(HEADING_STYLE, f"■ {escape(OVERNIGHT_TITLE)}"), overnight,
             _p(HEADING_STYLE, f"■ {escape(FX_RATE_TITLE)}"),
             _items([f"{escape(issue_label(r))}: {_sentence(r.statement, r.numbers, r.shortfall)}" for r in v.issues])]
    if v.others:
        parts.append(_p(HEADING_STYLE, f"■ {escape(OTHERS_TITLE)}"))
        parts.append(_items([_sentence(s.statement, s.numbers, s.shortfall) for s in v.others]))
    if v.groups:
        parts.append(_p(HEADING_STYLE, f"■ {escape(OUTLOOK_TITLE)}"))
        # 개장 흐름 그림은 ETF 예상 바로 위에 둔다.
        parts.extend(_chart(slot) for slot in charts)
        for title, rows in v.groups:
            if title:
                parts.append(_p(GROUP_STYLE, escape(title)))
            parts.append(f'<ul style="{LIST_STYLE}">{"".join(_outlook_item(row) for row in rows)}</ul>')
    if v.weak:
        parts.append(_p(DISCLAIMER_STYLE, escape(f"{WEAK_TITLE} {len(v.weak)}건")))
        parts.extend(_p(SMALL_STYLE, escape(f"- {label}: {shortfall}")) for label, shortfall in v.weak)
    return parts


def _rule_based_morning(sections: tuple[Section, ...], v: MorningView) -> list[str]:
    """LLM 없이 코드가 쓴 본문(또는 근거 부족 답): 항목별 숫자와 이슈 칸 대체 줄."""
    parts = [_section(s) for s in sections if s.name != ITEM_RESEARCH and not s.hidden]
    if v.has_output:
        parts.append(_p(HEADING_STYLE, escape(OVERNIGHT_TITLE)))
        parts.append(_p(ITEM_STYLE, escape(DAILY_INSUFFICIENT)))
    parts.extend(_post_close_issues(v, "근거"))
    return parts


def render_html(i: DailyInput, sections: tuple[Section, ...], output: DailyOutput | None,
                status_text: str | None = None, chart: ChartSlot | None = None,
                charts: tuple[ChartSlot, ...] = ()) -> str:
    """chart는 마감 후 판의 하루 등락 그림, charts는 선 그래프(아침 판 개장 흐름, 마감 후 판 장중·기간 흐름)다."""
    title, scope = headline(i)
    if i.edition == EDITION_POST_CLOSE:
        return _render_post_close(i, sections, output, status_text, chart, charts)
    parts = [f'<h1 style="{TITLE_STYLE}">{escape(title)}</h1>', _p(RANGE_STYLE, escape(scope))]
    v = morning_view(i, sections, output)
    parts.extend(_morning_body(v, charts) if v.has_output and not v.insufficient else _rule_based_morning(sections, v))
    if v.prev_moves is not None:
        parts.append(_p(HEADING_STYLE, f"■ {escape(PREV_MOVES_TITLE)}"))
        parts.append(_list(v.prev_moves))
    parts.append(_p(DISCLAIMER_STYLE, escape(DAILY_DISCLAIMER)))
    if v.groups:
        parts.append(_p(SMALL_STYLE, escape(OUTLOOK_NOTE)))
    if status_text:
        parts.append(_status(status_text))
    if v.evidence:
        rows = "".join(f'<li style="{SMALL_STYLE}">{escape(describe)}</li>' for _, describe in v.evidence)
        parts.append(_p(SMALL_STYLE, "근거:") + f'<ol style="{LIST_STYLE};font-size:12px;color:{MUTED_COLOR}">{rows}</ol>')
    return (f'<html lang="ko"><body style="{BODY_STYLE}"><div style="{WRAP_STYLE}">'
            f'{"".join(parts)}</div></body></html>')


def _render_post_close(i: DailyInput, sections: tuple[Section, ...], output: DailyOutput | None,
                       status_text: str | None, chart: ChartSlot | None, charts: tuple[ChartSlot, ...] = ()) -> str:
    v = post_close_view(i, sections, output)
    title, scope = headline(i)
    parts = [f'<h1 style="{TITLE_STYLE}">{escape(title)}</h1>', _p(RANGE_STYLE, escape(scope)),
             _p(CONCLUSION_STYLE, _rate_spans(escape(conclusion(i, output)))), _p(ITEM_STYLE, _rate_spans(escape(v.market))),
             *_post_close_summary(v), *_post_close_issues(v)]
    if chart is not None:
        parts.append(_chart(chart))
    # 하루 등락 다음에 장중 흐름, 1개월, 6개월 차례로 둔다.
    parts.extend(_chart(slot) for slot in charts)
    parts.append(_post_close_etfs(v))
    parts.append(_post_close_review(v))
    parts.append(_p(DISCLAIMER_STYLE, escape(DAILY_DISCLAIMER)))
    if status_text:
        parts.append(_status(status_text))
    parts.append(_post_close_sources(v))
    return (f'<html lang="ko"><body style="{BODY_STYLE}"><div style="{WRAP_STYLE}">'
            f'{"".join(parts)}</div></body></html>')
