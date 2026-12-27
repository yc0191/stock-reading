"""ETF와 관계없는 기사 걸러내기. Kafka를 모르며 ETF 정보와 기사를 인자로 받는다.

뉴스 서비스는 종목 태그로 기사를 모아 주므로 그 ETF와 상관없는 기사가 섞일 수 있다. ETF 이름·추종 대상·구성 종목 이름이
제목과 요약에 하나도 나오지 않는 기사는 그 ETF의 이유 근거로 쓰지 않는다(구성 종목 이름은 제목에 있어야 한다). 띄어쓰기와 대소문자는 무시하고, ETF 이름은
운용사 접두어를 뗀 나머지로도 비교한다. 비교할 이름이 없는 ETF(정보가 비어 온 ETF)는 거르지 않고 그대로 둔다.
"""
from __future__ import annotations

import re
from typing import Iterable

from briefing.config import DEFAULT_DAILY_SETTINGS, DailySettings
from briefing.sources import Article, EtfInfo

# 한 글자 이름은 아무 글에나 들어 있어 비교 대상에서 뺀다.
MIN_TERM_LENGTH = 2
_BRAND = re.compile(r"[A-Z][A-Z0-9]*")
_LETTER = re.compile(r"[A-Za-z가-힣]")


def _normalize(text: str) -> str:
    """띄어쓰기와 대소문자 차이로 같은 이름을 놓치지 않게 맞춘다."""
    return re.sub(r"\s+", "", text).casefold()


def _without_brand(name: str) -> str | None:
    """이름 첫 낱말이 영문 대문자·숫자뿐인 브랜드(운용사 접두어)이면 그것을 뗀 나머지. 뗄 것이 없거나 나머지에
    글자가 없으면(숫자·기호뿐이면 '1200원' 같은 아무 기사에나 걸린다) None."""
    first, _, rest = name.strip().partition(" ")
    return rest if _LETTER.search(rest) and _BRAND.fullmatch(first) else None


def _trimmed(name: str, settings: DailySettings) -> str | None:
    """공백을 없앤 이름에서 앞의 나라 이름과 끝의 접미어를 뗀 것. 뗄 것이 없거나 나머지에 글자가 없으면 None."""
    text = _normalize(name)
    for prefix in settings.relevance_country_prefixes:
        if text.startswith(prefix):
            text = text[len(prefix):]
            break
    for suffix in settings.relevance_suffixes:
        if text.endswith(suffix):
            text = text[:-len(suffix)]
            break
    return text if text != _normalize(name) and _LETTER.search(text) else None


def _term_groups(info: EtfInfo | None, settings: DailySettings) -> tuple[tuple[str, ...], tuple[str, ...]]:
    """(ETF 이름·추종 대상 비교어, 구성 종목 이름 비교어). 정보가 없으면 둘 다 비어 있다."""
    if info is None:
        return (), ()
    base = [n for n in (info.name, _without_brand(info.name) if info.name else None, info.tracks) if n]
    common = frozenset(_normalize(t) for t in settings.relevance_common_terms)

    def usable(names: Iterable[str | None]) -> tuple[str, ...]:
        return tuple(dict.fromkeys(n for n in (_normalize(n) for n in names if n)
                                   if len(n) >= MIN_TERM_LENGTH and n not in common))
    own = usable((*base, *(_trimmed(n, settings) for n in base)))
    return own, tuple(t for t in usable(m.name for m in info.members) if t not in own)


def market_terms(info: EtfInfo | None, settings: DailySettings = DEFAULT_DAILY_SETTINGS) -> tuple[str, ...]:
    """미국 종목을 담은 ETF의 기사에 시장 단어가 있으면 관계있다고 본다. 그렇지 않은 ETF는 비어 있다."""
    if info is None or not info.us_tickers():
        return ()
    return tuple(_normalize(t) for t in settings.relevance_us_market_terms)


def is_related(article: Article, terms: tuple[str, ...], title_terms: tuple[str, ...] = ()) -> bool:
    """terms는 제목이나 요약에, title_terms는 제목에 나와야 한다."""
    text = _normalize(f"{article.title} {article.summary}")
    title = _normalize(article.title)
    return any(term in text for term in terms) or any(term in title for term in title_terms)


def split_related(info: EtfInfo | None, articles: Iterable[Article],
                  settings: DailySettings = DEFAULT_DAILY_SETTINGS) -> tuple[tuple[Article, ...], tuple[Article, ...]]:
    """(남긴 기사, 뺀 기사). 순서는 그대로다. 비교할 이름이 없으면 모두 남긴다.

    구성 종목 이름은 제목에 있어야 한다. 요약의 한 절에 종목 이름이 스치기만 한 기사(다른 나라 증시 마감 기사 등)가
    그 ETF의 기사로 들어오지 않게 하려는 것이다."""
    articles = tuple(articles)
    own, members = _term_groups(info, settings)
    if not own and not members:
        return articles, ()
    own += market_terms(info, settings)
    kept = tuple(a for a in articles if is_related(a, own, members))
    return kept, tuple(a for a in articles if not is_related(a, own, members))
