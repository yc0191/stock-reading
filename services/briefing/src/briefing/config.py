"""근거 조회 흐름의 설정값. 코드에 숫자를 박지 않고 여기서만 정한다."""
from __future__ import annotations

from dataclasses import dataclass
from datetime import time, timedelta


@dataclass(frozen=True)
class CoreSettings:
    # 변동 시각 T 이후 이 시간 안에 나온 기사·시세도 근거 조회 구간에 넣는다.
    delta: timedelta = timedelta(minutes=5)
    evidence_window: timedelta = timedelta(hours=24)
    market_lookback: timedelta = timedelta(minutes=5)
    collection_wait_limit: timedelta = timedelta(minutes=30)
    recent_completions: int = 10
    # 시세 이력은 T−5분~T+Δ 구간을 이 간격으로 솎아 받는다. 구간은 양끝을 포함하므로 10분 구간을 10초로 나누면
    # 61칸이다. 상한이 칸 수보다 작으면 마지막 칸이 늘 잘리고 LLM 입력에 잘림이 붙는다.
    history_interval: timedelta = timedelta(seconds=10)
    max_history_points: int = 61
    max_articles: int = 50
    # 공시는 하루 한 번(장 시작 전) 받으므로 +Δ를 두지 않는다. 미국 금요일 장 마감 뒤 공시를 월요일 변동에서 놓치지 않게 72시간을 본다.
    filings_window: timedelta = timedelta(hours=72)
    max_filings: int = 20
    # 배경 자료(환율·지수·시장종합·일봉)와 해외 등락률은 받은 시각이 이 기간보다 오래되면 없음으로 본다.
    background_window: timedelta = timedelta(days=4)
    max_background_bytes: int = 32 * 1024
    # 급변동의 시장 비교에 쓴 지수(시장종합)를 변동 시각보다 이 시간 넘게 앞서 받았으면, 비교 문장에 그 받은 시각을 밝힌다.
    # 비교는 그대로 하고, 오래된 값과 비교했다는 것만 드러낸다(#66).
    market_stale_after: timedelta = timedelta(minutes=10)
    # 짧은 시간 변동 메일의 'N분 새'에 쓸 수 있는 가장 큰 N. 시세처리기의 짧은 시간 변동 구간 길이(market.window-minutes, 10분)와
    # 같은 값이어야 한다. 변동률은 그 구간 안의 값인데, 이어지는 변동을 다시 보낼 때는 변동 시각이 처음 시각에 고정돼
    # 감지 시각과의 차이가 구간보다 커진다. 그때 큰 N을 쓰면 거짓이 되므로 분을 쓰지 않는다.
    window_move_max_minutes: int = 10
    # 아침 판의 개장 시세 범위: 판 날짜의 장 시작 시각(한국 시간)부터 판 시각까지. 판이 늦게 시작해도 판 시각에서 이 길이보다
    # 멀리 거슬러 읽지 않는다. 판 시각 뒤에 받은 시세는 쓰지 않는다(상태형 자료).
    open_flow_start: time = time(9, 0)
    open_flow_max_window: timedelta = timedelta(minutes=30)
    # 데일리 판 그래프용 장중 흐름의 시세 범위: 판 날짜의 장 시작 시각(한국 시간)부터 판 시각까지(아침 판 09:00~판 시각, 마감 후 판은
    # 하루 전체). 판 시각에서 이 길이보다 멀리 거슬러 읽지 않으며, 마감 후 판 한도 시각(17:30)에도 09:00부터 읽히게 9시간으로 둔다.
    # 판 시각 뒤에 받은 시세는 쓰지 않는다(상태형 자료). 그래프에만 쓰고 LLM 입력에는 넣지 않는다.
    intraday_series_start: time = time(9, 0)
    intraday_series_max_window: timedelta = timedelta(hours=9)
    max_tickers: int = 100
    # LLM 입력에 넣는 ETF 구성 종목 수. 비중 순위가 높은 종목부터 이 수까지 넣는다.
    max_etf_members: int = 10
    # 레벨 상 리포트의 원인 칸(detail, meaning, conflict) 하나의 글자 수 상한(공백 포함). 근거 번호 표시는 코드가 붙이므로
    # 세지 않는다. 넘는 출력은 거부하고 다시 부른다. 제목(title)에는 적용하지 않는다.
    max_cause_chars: int = 60
    # 같은 종목의 market.move는 바로 처리하지 않고 모은다. 마지막 변동 뒤 이 시간 동안 같은 종목 변동이 더 없으면 모인 변동으로
    # 작업 하나를 만든다. 변동이 계속 와도 첫 변동부터 최대 이 시간이 지나면 그때까지 모인 것으로 만든다(영영 밀리지 않게).
    # 0이면 변동마다 바로 작업을 만든다(기본). 급변동 메일을 변동 뒤 약 10분 안에 보내려는 것이며, 같은 종목 중복은 시세처리기가 막는다.
    move_quiet_period: timedelta = timedelta(0)
    move_max_wait: timedelta = timedelta(minutes=30)
    # 같은 eventId 중복 처리를 위해 기억하는 작업 키 수. 메모리가 무한히 늘지 않게 한다.
    remembered_jobs: int = 10000
    # 근거 부족 시 재검색: 검색어 LLM이 낼 수 있는 검색어 수, 검색어 LLM 시도 횟수, 재검색 완료 알림을 기다리는 상한.
    # 재검색 기사 조회는 저장 끝 알림(news.stored)을 받은 뒤 한 번만 하고, 다시 부르는 규칙은 QuerySettings를 따른다.
    max_research_queries: int = 3
    research_query_attempts: int = 3
    research_wait_limit: timedelta = timedelta(minutes=5)
    # 근거가 약한 문장 단위 재검색: 문장 하나를 찾는 최대 횟수(처음 찾기 포함), 작업 하나가 보낼 수 있는 재검색 요청 합계,
    # 작업 하나의 재검색 전체 시간. 요청 합계를 넘는 문장은 찾지 않고 '근거 약함'을 남기고, 전체 시간이 지나면 그때의 본문으로 낸다.
    research_rounds_per_sentence: int = 2
    max_research_requests: int = 10
    # 변동부터 메일 이벤트까지 약 10분 안에 끝내려고 4분으로 둔다(T+5분 재검색, 근거 조회, 첫 본문 뒤의 시간).
    research_total_limit: timedelta = timedelta(minutes=4)
    # 정기 뉴스 수집을 기다리지 않고, 변동 시각 T 뒤 이 시간이 되면 ETF 이름과 비중 상위 구성 종목 이름으로 먼저 재검색한다.
    # 그 재검색 완료도 정기 수집 완료와 같이 '수집 완료'로 본다. 검색어 수는 max_research_queries를 쓴다.
    early_research_delay: timedelta = timedelta(minutes=5)
    # 같은 사건 기사 묶기(급변동·데일리 LLM 입력 공통): 두 기사 제목의 낱말 겹침 비율(공통 낱말 수 / 두 제목 낱말 합집합 수)이
    # 이 이상이고, 공통 낱말이 이 수 이상이며, 발행 시각 차이가 이 이내이면 같은 사건으로 본다. 묶음 안의 모든 기사 쌍이 맞아야 한다.
    # 낱말은 제목 앞의 [속보] 같은 괄호 머리말을 떼고 글자·숫자로 자른 것 중 이 길이 이상만 센다.
    article_group_min_overlap: float = 0.3
    article_group_min_shared_words: int = 2
    article_group_max_gap: timedelta = timedelta(hours=6)
    article_group_min_word_length: int = 2
    # 레벨 상 메일의 장중 차트: 이 시각(한국 시간)부터 변동 delta 뒤까지 이 간격으로 그린다. 한 장(PNG)과 이벤트 전체(JSON 바이트)가
    # 넘으면 그림만 빼고 글자판+HTML로 보낸다(데일리 판과 같은 상한, 브리핑 Kafka 발행 한도 1MB 안).
    chart_start: time = time(9, 0)
    chart_interval: timedelta = timedelta(seconds=60)
    max_chart_points: int = 500
    max_mail_image_bytes: int = 300 * 1024
    max_mail_event_bytes: int = 900 * 1024


@dataclass(frozen=True)
class StoreSettings:
    # 실패 기록 저장은 수신 루프 안에서 불리므로, 다시 시도해도 루프가 오래 멈추지 않게 간격을 짧게 둔다.
    record_attempts: int = 3
    record_retry_interval: timedelta = timedelta(milliseconds=500)
    # 작업 로그(job_log)와 수집 완료 기록(collection_completed)을 두는 기간. 지난 줄은 하루 한 번 지운다(retention.py).
    # job_run은 작고 같은 날 같은 판을 한 번만 만드는 확인에 쓰므로 지우지 않는다.
    log_retention: timedelta = timedelta(days=30)
    # 지우는 시각(한국 시간). 마감 후 판(16:30 시작)이 끝난 뒤로 둔다.
    cleanup_at: time = time(20, 0)


@dataclass(frozen=True)
class QuerySettings:
    """시세처리기·뉴스처리기 내부 조회 API 호출의 재시도 규칙. 급변동·데일리 판·재검색이 함께 쓴다."""

    # 한 번 호출의 응답 제한. 연결 실패·시간 초과·5xx만 다시 부르고, 4xx(잘못된 요청)는 다시 불러도 같으므로 그만둔다.
    # 연결부터 응답을 다 읽기까지 시도 전체의 마감이다(http_queries.post_json).
    call_timeout: timedelta = timedelta(seconds=10)
    # 시세처리기 데일리 자료 조회(QueryKind.DAILY, 데일리 판만 씀)의 응답 제한. 마감 후 판은 ETF마다 하루 전체 장중 흐름을 함께
    # 받아 10초를 넘기므로 따로 길게 둔다. 판 메일은 늦어도 되고 급변동 메일은 빨라야 해서 나머지 조회는 call_timeout을 쓴다.
    daily_call_timeout: timedelta = timedelta(seconds=60)
    max_attempts: int = 4
    # 시도 사이 간격. n번째 실패 뒤 n번째 값을 쉰다(최대 시도 4번이라 3개). 최악은 4×10초 + 22초 = 62초다.
    # 데일리 자료 조회는 4×60초 + 22초 = 4분 22초로, 판 한도 시각(DailySettings)과 멈춤 기준(stuck_after)보다 짧다.
    retry_intervals: tuple[timedelta, ...] = (timedelta(seconds=2), timedelta(seconds=5), timedelta(seconds=15))
    # 동시에 기다리는 호출 수. 호출은 이 수의 작업 스레드에서 돌고 수신 루프는 기다리지 않는다. 시세처리기·뉴스처리기
    # 요청 스레드(각 8개)보다 크지 않게 둔다.
    max_workers: int = 8


DEFAULT_SETTINGS = CoreSettings()
DEFAULT_STORE_SETTINGS = StoreSettings()
DEFAULT_QUERY_SETTINGS = QuerySettings()


@dataclass(frozen=True)
class DailySettings:
    """데일리 브리핑(아침 판, 마감 후 판)의 설정값."""

    # 판 하나가 보낼 수 있는 문장 단위 재검색 요청 합계. 판은 ETF마다 문장이 있어 급변동(CoreSettings)보다 크게 둔다.
    # 요청은 처음에 한꺼번에 나가므로 늘려도 전체 시간 상한(CoreSettings.research_total_limit)은 그대로다.
    max_research_requests: int = 20
    # 재검색 한 번이 가져온 기사 중 다시 쓰기 입력에 붙이는 최대 건수. 같은 사건으로 겹치는 뒤 기사를 먼저 뺀 다음 찾은 순서로 자른다.
    # 입력이 크면 다시 쓸 때마다 같은 기사를 읽는 비용이 늘어서 둔다. 15건은 재검색 한 번마다이고 판 전체 누적 상한은 아니다.
    # 겹침은 이미 붙인 다른 문장의 재검색 기사와도 비교해 뺀다(이미 붙인 기사는 인용됐을 수 있어 빼지 않는다).
    # 급변동(CoreSettings)에는 적용하지 않는다.
    research_article_limit: int = 15

    # 범위 시작은 예정 시각에서 직전 평일의 같은 시각이다. 그래도 이보다 오래 거슬러 가지 않는다.
    max_lookback: timedelta = timedelta(days=7)
    # 다시 부르는 규칙은 급변동 근거 조회와 같다(QuerySettings).
    max_response_bytes: int = 32 * 1024
    max_etfs: int = 50
    max_tickers: int = 100
    max_filings: int = 20
    # LLM 입력에 넣는 ETF 구성 종목 수(ETF마다). 비중 순위가 높은 종목부터 넣는다.
    max_etf_members: int = 10
    # 두 판: ETF마다 요청하는 종목·구성 종목 기사 건수(최신순). 범위는 판 범위와 같다. 요청에는 시장 전체 기사를 따로 세는
    # 칸(marketWideMaxArticles = market_max_articles)도 함께 보내, 하루 수백 건인 시장 전체 기사가 종목 기사 자리를 빼앗지
    # 않게 한다. 관련성 거르기에서 빠지는 기사가 있어도 ETF 칸(etf_max_articles)이 차도록 ETF 칸보다 넉넉히 받는다.
    etf_request_articles: int = 10
    # 두 판: ETF마다 ETF 칸에 남기는 기사 건수(관련도 순, 같은 관련도는 최신순)
    etf_max_articles: int = 5
    # 두 판: 뉴스처리기가 시장 전체("*")라고 표시한 기사를 환율·금리·전 거래일·밤사이·그 밖의 이슈 칸의 근거로 입력에
    # 담는 건수 상한(최신순)이자 ETF 기사 요청의 시장 전체 건수. 재검색 없이 첫 작성에서 거시 기사를 받기 위한 것이다.
    market_max_articles: int = 10
    # 마감 후 판의 미국 구성 종목 이슈: 비중 상위 몇 개 안의 종목을 보는지, 직전 미국 장 등락률 절댓값(%)이 이 이상이면
    # 이슈, ETF마다 보여 주는 종목 수 상한. 범위 안 공시가 있는 종목도 이슈다.
    member_rank_limit: int = 10
    member_move_percent: float = 3.0
    member_issues_per_etf: int = 3
    # 마감 후 판의 눈에 띄는 점 후보: 업종이 같은 ETF 둘이 반대로 움직였다고 볼 최소 등락률 절댓값(%),
    # 같은 방향으로 크게 움직였다고 볼 등락률 절댓값(%)과 묶음으로 치는 최소 ETF 수.
    opposite_move_percent: float = 0.5
    cluster_move_percent: float = 2.0
    cluster_min_size: int = 3
    # 재검색에서 빼는 '시장과 같은 방향': ETF 등락과 코스피 종합 등락의 부호가 같고 두 등락률 차이(절댓값, %p)가 이 이내일 때만.
    market_same_direction_gap_percent: float = 1.0
    # 세계지수 대륙구분 중 미국 지수가 든 값(market 설정 world-index-continents의 아메리카).
    us_index_target: str = "C"
    # 마감 후 판 기준 시각(한국 시간)이 이보다 이르면 그날 장이 아직 열리지 않은 것으로 본다(일봉이 모두 등락 0.00일 때만).
    market_open: time = time(9, 0)
    # 아침 판의 전 거래일 한국 증시: 판 날짜 0시(한국 시간) 전에 받은 마지막 시장종합을 쓰되, 받은 시각이 이보다 이르면 마감 등락률이
    # 아니라고 보고 자료 없음으로 둔다. 장중 수집의 마지막 회차(15:30)는 장이 끝나는 순간의 값이라 종가가 반영됐는지 알 수 없어,
    # 마감 후 수집(16:30, 재시도 16:48까지) 값만 통과하도록 그 사이 시각으로 둔다. 범위는 배경 자료와 같은 CoreSettings.background_window다.
    prev_close_after: time = time(16, 0)
    # 장 시작부터 이 시각 전까지의 급변동은 급변동 리포트를 만들지 않고 버린다(move_merge.py). 수집기가 아침 판 시작 알림을 내는
    # 시각(collector.daily-briefing.morning-cron 기본 평일 09:10)과 같아야 한다.
    morning_merge_end: time = time(9, 10)
    # 장 시작 구간 버림을 켠다. 수집기의 데일리 판 시작 알림을 켜는 값(collector.daily-briefing.enabled =
    # COLLECTOR_DAILY_BRIEFING_ENABLED)과 짝이다. 아침 판이 없는 환경에서는 꺼져 있어 그 시간대도 바로 리포트를 만든다.
    morning_merge_enabled: bool = False
    # 장 시작 구간 버림이 기억하는 eventId 수. 급변동 묶음기(remembered_jobs)와 같은 상한이다.
    remembered_move_ids: int = 10000
    # 기사가 그 ETF와 관계있는지 볼 때 추종 대상·ETF 이름에서 앞의 나라 이름과 끝의 접미어를 뗀 것도 비교어로 쓴다
    # (예: '미국 나스닥100 지수' → '나스닥100'). 뗀 결과가 숫자·기호뿐이거나 2글자 미만이면 쓰지 않는다.
    relevance_country_prefixes: tuple[str, ...] = ("미국", "한국", "중국", "일본", "인도", "베트남", "유럽", "글로벌")
    relevance_suffixes: tuple[str, ...] = ("지수",)
    # ETF 이름에서 떼어 낸 비교어가 이 말과 같으면(띄어쓰기·대소문자 무시) 쓰지 않는다. 투자 방식·상품 종류를 뜻하는 흔한 말이라
    # 그 ETF와 상관없는 기사에도 나온다(예: '배당'). 영문 두 글자('ai')는 다른 영어 낱말 안에도 들어 있다.
    relevance_common_terms: tuple[str, ...] = ("배당", "고배당", "성장", "가치", "우량", "테마", "액티브", "레버리지",
                                               "인버스", "ai", "it", "etf")
    # 관련도 순서에서 추종 대상을 공백으로 쪼갠 주제 낱말이 제목에 있는 기사를 요약에만 이름이 있는 기사보다 앞에 둔다(#138).
    # 이 말(와 나라 이름·숫자뿐인 낱말)은 주제 낱말에서 뺀다. 가격·지수는 어느 ETF 기사에나 나온다.
    relevance_topic_stop_terms: tuple[str, ...] = ("가격", "지수", "krx", "etf")
    # 한 글자 주제 낱말('금')은 제목의 낱말 맨 앞에서 홀로 있거나 뒤에 이 글자들이 붙을 때만 센다('금리'·'금융'·'자금'은 제외).
    # 목록에 없는 합성어는 놓친다.
    relevance_one_char_followers: tuple[str, ...] = ("값", "빛", "시세", "현물", "가격", "선물", "이", "은", "는", "을", "를", "의", "도", "과", "와")
    # 구성 종목에 미국 종목이 있는 ETF는 이 시장 단어가 제목·요약에 있는 기사도 남긴다.
    relevance_us_market_terms: tuple[str, ...] = ("뉴욕증시", "미국증시", "월가", "나스닥", "S&P", "다우존스", "다우지수", "wall street")
    # 마감 후 판의 아침 예상 대조 보합 폭(%): 실제 등락 절댓값이 이 값 이하이면 보합이다. 보합 예상은 보합일 때만, 상승 예상은
    # 등락이 +폭을 넘을 때만, 하락 예상은 -폭 아래일 때만 맞음이다.
    flat_band_percent: float = 0.3
    # 마감 후 판의 그날 급변동 요약에 보여 주는 최대 건수. 넘으면 '외 N건'으로 줄인다.
    max_move_lines: int = 20
    llm_max_attempts: int = 3
    # 같은 판 시작 알림(daily.collection.completed) 중복 처리를 막기 위해 기억하는 eventId 수.
    remembered_notices: int = 1000
    # 한도 시각(한국 시간, 평일): 수집기의 판 시작 알림이 이 시각까지 오지 않으면 있는 자료로 판을 스스로 시작하고 판에
    # '자료가 낡았을 수 있음'을 표시한다. 수집기 알림 시각(아침 09:10, 마감 후 수집 16:30 뒤)보다 뒤여야 한다.
    morning_deadline: time = time(9, 20)
    post_close_deadline: time = time(17, 30)
    # 한도 시각 안전장치를 켠다. 장 시작 구간 버림(morning_merge_enabled)과 같은 환경변수(COLLECTOR_DAILY_BRIEFING_ENABLED)로 켠다.
    # 수집기 알림을 꺼 둔 로컬에서 평일마다 판이 저절로 나가지 않게 한다.
    deadline_enabled: bool = False
    # 서버 상태 절의 '주의': 판 시각에 시작한 지 이만큼 넘게 진행 중인 작업은 멈춘 것으로 본다.
    stuck_after: timedelta = timedelta(minutes=30)
    # 메일 본문 이벤트(briefing.daily.generated)의 그림 크기 상한. 그림 한 장(base64를 푼 크기)과 이벤트 전체(JSON 바이트)가
    # 넘으면 그림만 빼고 글자판+HTML로 보낸다. 그림은 한 판에 4장까지다.
    max_chart_images: int = 4
    # 그래프용 자료의 상한. 장중 흐름은 ETF마다 1분에 한 점이며 정규장 391분이 다 들어가게 둔다. 기간 종가는 ETF마다 최근 거래일
    # 수이며 6개월(약 125거래일)이 들어가게 둔다. 시세처리기의 안전 상한(market.daily.intraday-max-points, daily-closes-max)보다
    # 크지 않게 둔다.
    max_intraday_points: int = 420
    max_daily_closes: int = 130
    max_chart_image_bytes: int = 300 * 1024
    max_event_bytes: int = 900 * 1024


DEFAULT_DAILY_SETTINGS = DailySettings()
