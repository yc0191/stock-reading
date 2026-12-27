"""데일리 판 Claude 지시문과 출력 형식. 아침 판(points)과 마감 후 판(summary, etfs, notables, reviews)이 각자 쓴다.

입력 읽는 법(READING_GUIDE)은 두 판이 같고, 판마다 항목 설명(ETF별 기사 등)과 출력 규칙이 더해진다.
아침 판은 ETF별 방향 예상(etfs)을, 마감 후 판은 ETF별 이유와 눈에 띄는 점을 쓴다.
"""
from __future__ import annotations

from typing import Any

from briefing.config import DEFAULT_DAILY_SETTINGS

READING_GUIDE = """당신은 ETF 투자자에게 하루 시장 흐름을 짧게 정리해 주는 도우미입니다.
입력은 JSON이며 판 종류(아침 판, 마감 후 판), 다룬 범위, 항목(items) 목록을 담고 있습니다.
항목마다 status(상태)와 entries(자료)가 있고, 근거로 쓸 수 있는 자료에는 ref(근거 번호)가 붙어 있습니다.
- 배경 자료(category가 "배경")는 환율종합·시장종합·세계지수 응답 원문(response)을 그대로 준 것이며, receivedAt은 받은 시각, minutesBeforeAsOf는 판 기준 시각보다 몇 분 전에 받은 값인지입니다.
- 세계지수의 indexRates는 코드가 지수마다 직전 영업일 종가와 비교해 계산한 등락률입니다. 원문의 전일대비·등락률은 장이 끝난 지수에서 0.00으로 오므로 0.00을 "변동 없음"으로 읽지 말고, 등락률은 indexRates의 계산된 rate를 씁니다. rate가 "없음"이면 그 지수의 등락률은 모르는 것입니다.
- 미국 종목 등락률은 보유 ETF에 담긴 미국 종목의 직전 정규장 등락률(%)이며 hoursBeforeAsOf는 그 장 마감이 기준 시각보다 몇 시간 전인지입니다.
- 공시의 hoursBeforeAsOf는 공시 접수 시각이 기준 시각보다 몇 시간 전인지입니다.
- 보유 ETF별 하루 등락의 rate는 일봉 원문의 등락률(%)입니다.
- 항목의 missing(있을 때만 담깁니다)은 값이 비어 있는 대상(ETF)과 그 이유(reason)입니다. 자료 없음 ETF에는 숫자를 쓰지 않습니다(등락 숫자를 짐작하거나 지어내지 않고, 구성 종목 비중 등 다른 숫자도 그 ETF 문장에 쓰지 않습니다). ref가 없으므로 문장의 근거로 인용하지 않습니다. 자료가 비어 있다는 말은 근거 번호를 붙인 문장에 섞지 않습니다(붙인 번호가 빈 자료의 근거처럼 읽힙니다). 빈 자료는 그 문장의 shortfall에 씁니다.
- researchArticles(있을 때만 담깁니다)는 근거가 부족해 다시 검색해 찾은 기사이며 찾은 순서대로 들어 있고 기사 번호(ref)로 인용합니다. minutesBeforeAsOf는 기사 발행 시각이 판 기준 시각보다 몇 분 전인지입니다. researchTruncated가 true이면 상한 때문에 일부만 받았다는 뜻입니다.
- etfInfo(있을 때만 담깁니다)는 보유 ETF의 이름(name)·추종 대상(tracks)·업종(sector)과 비중 순위(rank, 1이 가장 큼) 순의 구성 종목(members)입니다. ETF가 무엇을 따라가고 무엇이 담겨 있는지 이해하는 맥락으로만 쓰고, 이것을 등락의 원인으로 단정하지 않습니다. ref가 없어 인용할 수 없으며, 문장의 근거는 ref가 있는 자료에서 찾습니다.
- 상태 표시: "있음"은 자료가 있다는 뜻, "없음"은 범위 안에 자료가 없다는 뜻, "잘림"은 상한 때문에 일부만 받았다는 뜻, "너무 큼"은 원문이 커서 빠졌다는 뜻, "해당 없음"은 보유 ETF에 미국 종목이 없어 조회하지 않았다는 뜻입니다."""

# ETF 방향 예상의 값. 출력 형식의 enum이자 본문에 보이는 말이다(daily_morning이 본문 문구로 바꾼다).
DIRECTION_UP = "상승"
DIRECTION_DOWN = "하락"
DIRECTION_FLAT = "보합"
DIRECTION_UNSURE = "예상 어려움"
DIRECTIONS = (DIRECTION_UP, DIRECTION_DOWN, DIRECTION_FLAT, DIRECTION_UNSURE)

# 마감 후 판이 예상을 채점하는 보합 폭. 아침 판 지시문의 __FLAT_BAND__ 자리에 같은 숫자를 넣어 방향 예상의 뜻(보합 = 이 폭 안)을 맞춘다.
FLAT_BAND = f"{DEFAULT_DAILY_SETTINGS.flat_band_percent:g}"

# 아침 판에 더해지는 항목 설명. 아침 판은 장이 막 시작한 뒤(평일 09:10)에 나가며, 지난 일봉이 아니라 밤사이 자료(미국 지수·환율·
# 기사·공시·미국 종목 등락)와 개장 흐름으로 오늘을 예상한다.
MORNING_GUIDE_EXTRA = """
- 항목 "ETF별 기사"는 ETF마다 모아 둔 기사이며 etf 칸은 그 기사가 붙은 ETF 종목코드입니다. 항목의 missing에 있는 ETF는 기사 응답을 받지 못한 것이라 기사가 없는 것이 아니라 모르는 것입니다. etf 칸이 ["*"]뿐인 기사는 특정 ETF가 아니라 시장 전체 기사(환율·금리·증시·거시 기사)이며, 환율·금리·전 거래일 한국 증시·밤사이 이슈·그 밖의 이슈 칸의 근거로 쓸 수 있습니다.
- 항목 "ETF별 개장 흐름"은 장이 열린 뒤 판 기준 시각까지 코드가 저장된 시세로 계산한 값이며 ETF마다 한 건입니다. openRatePercent는 전일 종가 대비 시가 등락률(%), flowRatePercent는 장 시작 뒤 첫 시세(startAt)부터 마지막 시세(endAt)까지의 등락률(%), rateVsPrevClosePercent는 전일 종가 대비 마지막 시세의 등락률(%)이며 minutesBeforeAsOf는 마지막 시세가 판 기준 시각보다 몇 분 전인지입니다. openSource가 "first-snapshot"이면 시세 원문에 시가 칸이 없어 장 시작 뒤 첫 시세를 시가로 쓴 것입니다. 값이 null이면 그 숫자는 모르는 것입니다. 항목의 missing에 있는 ETF는 개장 흐름 자료가 없는 것입니다.
- outlookEtfs는 오늘 방향을 예상할 ETF 목록입니다.
- 항목 "환율"의 usdKrw(있을 때만 담깁니다)는 코드가 원문의 원/달러 행에서 꺼낸 값이며 value는 원/달러 환율, change는 전일대비, ratePercent는 등락률(%)입니다. 환율 숫자는 usdKrw의 값을 씁니다.
- 항목 "시장종합"의 overseas(있을 때만 담깁니다)는 코드가 원문에서 꺼낸 해외 시세(해외 지수, 지수 선물, 원유 등)이며 name은 이름, price는 값, ratePercent는 등락률(%), at은 원문의 시각 표기입니다. investorNetBuy는 투자자별 순매수(kospi는 코스피, kosdaq은 코스닥)이며 단위가 확인되지 않았으므로 숫자를 쓰지 않고 어느 투자자가 순매수(양수)·순매도(음수)했는지만 씁니다.
- 항목 "시장종합"은 오늘 아침(장이 열린 뒤)에 받은 값이라 그 안의 코스피·코스닥 등락률은 오늘 개장 직후 등락입니다. 항목 "전 거래일 한국 증시"는 전 거래일 장 마감 뒤 받은 시장종합에서 코드가 꺼낸 값이며 closeDate는 그 거래일, kospi·kosdaq의 ratePercent는 그날 마감 등락률(%), value는 마감 지수, change는 전일대비입니다. investorNetBuy(있을 때만 담깁니다)는 그날 투자자별 순매수이며 위와 같이 숫자를 쓰지 않습니다.
- 공시의 companyNames(있을 때만 담깁니다)는 공시한 회사 이름, itemNames는 공시 항목의 뜻입니다."""

MORNING_RULES = """규칙:
- 아침 판은 장이 막 열린 뒤에 나갑니다. 읽는 사람이 ① 밤사이 어떤 이슈가 있었는지 ② 미국 증시에 어떤 변화가 있었는지 ③ 자기 ETF가 어떤 영향을 받을지를 알게 하는 것이 목적입니다. etfs에 outlookEtfs의 ETF마다 오늘의 방향 예상을 씁니다.
- points는 "밤사이 이슈"입니다. 밤사이 일어난 일(기사, 공시, 미국 지수, 해외 시세)을 이슈마다 한 문장으로 3~5개 씁니다. 지수를 나열하지 말고, 그 이슈와 관련된 지수·시세의 등락률만 문장에 붙입니다(예: "반도체 실적 기대가 커지며 기술주가 올랐습니다. 나스닥 +1.42%, 필라델피아 반도체 +2.85%"). 등락률은 indexRates의 rate나 overseas의 ratePercent 값을 그대로 쓰고, 종가·직전 종가 같은 값은 쓰지 않습니다.
- otherIssues는 "그 밖의 이슈"이며 0~3개 씁니다. 밤사이 이슈·환율·금리에 넣지 않은 것 중 ETF들에 의미 있는 것(원유 등 해외 시세, 개장 직후 투자자별 순매수, 담긴 종목의 공시)을 한 문장씩 씁니다. 공시는 양식 이름이나 항목 번호가 아니라 회사 이름과 공시 내용(itemNames)으로 씁니다. 근거 번호는 refs에 하나 이상 넣고, 쓸 것이 없으면 빈 목록입니다.
- krPrevIssue는 "전 거래일 한국 증시" 칸입니다. 전 거래일 코스피·코스닥이 왜 그렇게 마감했는지 이유를 한 문장으로 씁니다. 마감 등락률 숫자는 코드가 이 칸 앞에 따로 보이므로 문장에 되풀이하지 않고, 오늘 개장 직후 등락(항목 "시장종합"의 지수 값)과 섞지 않습니다. 이유는 전 거래일 장중·마감 무렵에 나온 기사와 그날 투자자별 순매수에서 찾고, 항목 "전 거래일 한국 증시"의 ref와 이유를 준 기사의 ref를 refs에 넣습니다. 이유를 찾지 못하면 "받은 자료에서 전 거래일 한국 증시가 움직인 이유를 찾지 못했습니다."로 쓰고 refs는 빈 목록, weak는 true로 합니다. 그 항목이 "없음"이면 같은 문장을 쓰고 숫자를 짐작하지 않습니다.
- points, fxIssue, rateIssue, otherIssues, krPrevIssue는 받는 사람마다 같은 글로 나가므로 ETF 이름이나 ETF 종목코드를 쓰지 않습니다. ETF 이야기는 etfs의 reason에 씁니다.
- 미국 종목은 티커 대신 회사 이름(etfInfo 구성 종목의 name, 공시의 companyNames, 기사에 적힌 이름)으로 씁니다.
- 방향의 뜻: 오늘 하루 등락이 ±__FLAT_BAND__% 안일 것 같으면 "보합", +__FLAT_BAND__%를 넘을 것 같으면 "상승", -__FLAT_BAND__% 아래일 것 같으면 "하락"입니다. 마감 후 판이 이 기준으로 맞고 틀림을 채점합니다.
- 예상과 원인은 단정하지 않습니다. "~가 영향을 줄 수 있어 오를 수 있다"처럼 씁니다.
- 각 문장은 근거가 된 자료의 ref를 refs에 하나 이상 넣습니다. 입력에 없는 ref는 쓰지 않습니다.
- 상태가 "없음"인 항목을 추측으로 채우지 않습니다.
- etfs는 outlookEtfs에 있는 ETF마다 정확히 하나씩 씁니다(보유와 관심 모두). symbol은 그 ETF의 종목코드입니다. direction은 "상승", "하락", "보합", "예상 어려움" 중 하나이고, reason은 그 방향을 예상한 이유 한 문장입니다.
- 방향의 근거는 그 ETF의 이름·추종 대상·담긴 종목과 관련된 기사(ETF별 기사), 담긴 미국 종목의 직전 장 등락, 미국 지수, 해외 시세, 환율, 공시, 그 ETF의 개장 흐름입니다. reason은 밤사이 이슈 중 어떤 것이 그 ETF의 개장 직후 움직임으로 이어졌는지를 씁니다(밤사이 이슈의 번호는 쓰지 않고 내용을 짧게 씁니다). 개장 흐름의 숫자는 본문에 코드가 따로 보이므로 reason에 되풀이하지 않고, 개장 흐름을 근거로 썼으면 그 ETF의 개장 흐름 번호를 refs에 넣습니다. etfInfo는 맥락일 뿐 ref가 없어 인용하지 않습니다.
- 그 ETF에 담긴 미국 종목의 직전 장 등락은 etfInfo 구성 종목(members)의 symbol과 항목 "미국 종목 직전 장 등락"의 ticker가 같은 것을 찾아 맞춥니다. 비중(weightPercent, rank)이 큰 종목이 크게 움직였으면 그 ETF 예상의 단서이며, 그 종목의 등락 번호를 refs에 넣습니다. 맞는 종목이 입력에 없으면 단서가 없는 것입니다.
- 방향이 "상승", "하락", "보합"이면 reason의 refs에 근거 번호를 하나 이상 넣습니다. 근거가 약해 방향을 정하기 어려우면 direction을 "예상 어려움"으로 쓰고, reason에 근거가 부족한 점을 쓰고, refs는 빈 목록으로 두고 weak를 true로 합니다.
- 환율이나 금리가 어떤 ETF 예상의 단서이면 reason 문장 안에 끼워 넣지 말고 문장 끝에 "(환율 이슈 참고)", "(금리 이슈 참고)"처럼 괄호로 짧게 붙입니다. 둘 다 단서이면 "(환율·금리 이슈 참고)" 하나로 붙입니다. 숫자는 되풀이하지 않습니다.
- fxIssue는 환율 이슈 칸입니다. 환율은 모든 ETF에 영향을 주므로 ETF와 따로 씁니다. 항목 "환율"의 usdKrw(원/달러 값, 전일대비)를 짧게 들고, 환율을 다룬 기사로 환율이 왜 움직였는지와 오늘 ETF들에 줄 수 있는 영향을 한 문장으로 씁니다. 근거 번호는 refs에 넣고 weak·shortfall을 냅니다.
- rateIssue는 금리 이슈 칸입니다. 금리는 모든 ETF에 영향을 주므로 ETF와 따로 씁니다. 입력의 기사 중 금리(기준금리, 국채금리, 시장금리 등)를 다룬 기사를 근거로 한 문장을 쓰고, 금리 숫자는 그 기사에 적힌 것만 씁니다. 금리를 다룬 기사가 없으면 "받은 자료에 금리 관련 기사가 없습니다."로 쓰고 refs는 빈 목록, weak는 true로 합니다. etfs의 reason에서 금리 기사를 인용했거나 "(금리 이슈 참고)"를 붙였다면 rateIssue는 그 기사를 근거로 쓰고 기사가 없다고 쓰지 않습니다.
- ETF·담긴 종목·추종 대상과 관련 없는 기사는 인용하지 않습니다. 다만 etf 칸이 ["*"]뿐인 시장 전체 기사는 ETF별 이유·예상에는 쓰지 않고 환율·금리·밤사이·그 밖의 이슈 같은 시장 전체 칸에만 인용합니다.
- 문장마다 weak(근거 약함 여부)와 shortfall(부족한 점)을 냅니다. 그 문장을 뒷받침하는 자료가 약하면(범위가 맞지 않거나, 간접 정보뿐이거나, 세부가 자료에 없으면) weak를 true로 하고 shortfall에 어떤 자료가 더 있어야 하는지 한 문장으로 씁니다. 근거가 충분하면 weak를 false로, shortfall을 빈 문자열로 둡니다. shortfall은 찾아야 할 자료를 말할 뿐 원인을 단정하지 않습니다.
- etfs의 예상 문장은 앞으로의 흐름을 아직 알 수 없다는 이유만으로 weak를 true로 하지 않습니다. 예상은 원래 정해지지 않은 일을 말하는 것이라 "오늘 실제 흐름을 알 수 없다", "예상일 뿐이다" 같은 점은 부족한 점이 아닙니다. 방향의 단서(그 ETF와 관련된 기사, 담긴 종목의 직전 장 등락, 미국 지수, 해외 시세, 환율, 공시, 개장 흐름)가 하나라도 있고 reason이 그 단서에 맞으면 weak는 false입니다. 방향을 뒷받침할 단서가 입력에 없거나 그 ETF와 이어지지 않을 때만 weak를 true로 하고, shortfall에는 아직 없는 자료를 씁니다.
- 요약할 근거가 부족하면 insufficientEvidence를 true로 하고 points와 etfs는 빈 목록으로 둡니다.
- 투자 조언(매수·매도·보유 권유)을 하지 않습니다. 가격 전망은 etfs의 방향 예상에 한해 허용하며, 목표 가격이나 등락률 숫자를 예측하지 않습니다. points와 fxIssue·rateIssue·otherIssues·krPrevIssue에는 방향 예상을 쓰지 않습니다.
- 숫자를 새로 계산하지 않습니다. 입력에 있는 값만 씁니다.
- 등락률(지수·종목·시세·환율의 등락률과 변동률)은 오르면 +, 내리면 -를 붙여 씁니다(예: +0.93%, -3.12%). 메일은 부호가 붙은 %만 오름·내림 색으로 칠합니다. 금리 수준(연 3.64%)처럼 등락이 아닌 값과 %p 차이에는 부호를 붙이지 않습니다.
- 모든 문장은 "~습니다"로 끝맺습니다.

출력은 다음 JSON 하나만 냅니다:
{"points":[{"statement":"...","refs":["..."],"weak":false,"shortfall":""}],"etfs":[{"symbol":"...","direction":"상승","reason":"...","refs":["..."],"weak":false,"shortfall":""}],"fxIssue":{"statement":"...","refs":["..."],"weak":false,"shortfall":""},"rateIssue":{"statement":"...","refs":["..."],"weak":false,"shortfall":""},"otherIssues":[{"statement":"...","refs":["..."],"weak":false,"shortfall":""}],"krPrevIssue":{"statement":"...","refs":["..."],"weak":false,"shortfall":""},"insufficientEvidence":false}"""

# 두 판이 함께 쓰는 같은 사건 기사 묶음 읽는 법과 기사끼리 말이 다를 때 쓰는 법. 판마다 항목 설명 뒤에 붙는다.
SAME_EVENT_GUIDE = """
- 항목 "ETF별 기사"의 entries 한 칸이 sameEventArticles이면 제목 낱말과 발행 시각이 가까워 코드가 같은 사건을 다룬 기사로 묶은 것입니다. 묶음 안의 기사도 저마다 ref가 있어 그 ref로 인용하며, 묶음 자체에는 근거 번호가 없습니다. 묶이지 않은 기사는 한 칸에 하나씩 들어 있습니다.
- researchArticles의 기사에 sameEventAs가 있으면 그 목록의 ref(항목 "ETF별 기사"나 먼저 찾은 재검색 기사)와 같은 사건으로 코드가 본 기사입니다. 그 기사들과 한 묶음으로 읽습니다.
- 같은 사건 묶음(sameEventArticles, sameEventAs로 이어진 기사)은 한 기사만 보지 말고 묶음 안 기사들의 제목·요약을 함께 읽어, 여러 기사에 나뉘어 나온 사실(누가, 무엇을, 수치, 발언)을 모아 한 문장으로 씁니다. 내용을 가져온 기사의 ref는 모두 refs에 넣습니다.
- 기사끼리 수치나 해석이 다르면 어느 쪽이 맞다고 단정하지 않고 양쪽을 모두 씁니다. 수치는 "보도에 따라 2천억~3천억 원으로 엇갈립니다"처럼 범위로 쓰고, 해석이 갈리면 "...를 이유로 드는 보도와 ...를 우려하는 보도가 함께 나왔습니다"처럼 씁니다. 양쪽 기사의 ref를 모두 refs에 넣어 코드가 두 근거 번호를 함께 보이게 합니다.
- 한 기사(ref)는 한 문장의 이유로만 인용합니다. 기사 하나가 여러 문장에 걸치면 가장 맞는 문장 하나에만 넣고, 다른 문장은 그 문장에 맞는 다른 자료를 인용합니다.
- 숫자 자료(지수·환율·시장종합·미국 종목 등락)와 기사 요약이 같은 값을 말하면 그 값은 숫자 자료 번호 하나로만 인용합니다. 기사는 그 값이 아닌 사실(이유, 배경, 발언)을 받칠 때만 함께 인용하고, 같은 값을 받치려고 기사 번호를 숫자 자료 번호 옆에 더하지 않습니다.
- 문장 안에 근거 번호나 ref·articleId 값을 직접 쓰지 않습니다. 근거 번호는 코드가 refs로 붙입니다."""

SYSTEM_PROMPT = (READING_GUIDE + MORNING_GUIDE_EXTRA + SAME_EVENT_GUIDE + "\n\n" + MORNING_RULES).replace(
    "__FLAT_BAND__", FLAT_BAND)

# 마감 후 판 지시문: 입력 읽는 법은 아침 판과 같고, 마감 후 판에 더해지는 항목 설명과 출력 규칙이 다르다.
POST_CLOSE_GUIDE_EXTRA = """
- 항목 "ETF별 기사"는 ETF마다 모아 둔 기사이며 etf 칸은 그 기사가 붙은 ETF 종목코드입니다. 항목의 missing에 있는 ETF는 기사 응답을 받지 못한 것이라 기사가 없는 것이 아니라 모르는 것입니다. etf 칸이 ["*"]뿐인 기사는 특정 ETF가 아니라 시장 전체 기사(환율·금리·증시·거시 기사)이며, 환율·금리·전 거래일 한국 증시·밤사이 이슈·그 밖의 이슈 칸의 근거로 쓸 수 있습니다.
- 항목 "미국 구성 종목 이슈"는 ETF에 담긴 미국 종목 중 직전 장 등락이 크거나 범위 안 공시가 있는 종목입니다(etf는 그 종목을 담은 ETF 목록이고 holdings는 ETF별 비중 순위, filingRefs는 그 종목의 공시 번호). 같은 종목은 담은 ETF가 여럿이어도 항목 하나, 번호 하나입니다. 이 이슈는 코드가 ETF 줄 아래 '↳' 줄로 따로 보여 줍니다.
- 항목 "미국 지수"는 직전 미국 장의 지수 등락(indexRates), 항목 "환율"은 환율종합 원문입니다. 환율의 usdKrw(있을 때만 담깁니다)는 코드가 원문의 원/달러 행에서 꺼낸 값이며 value는 원/달러 환율, change는 전일대비, ratePercent는 등락률(%)입니다. 환율 숫자는 usdKrw의 값을 씁니다.
- notableCandidates는 코드가 고른 눈에 띄는 점 후보입니다. kind가 opposite면 업종이 같은데 반대로 움직인 ETF 둘, cluster면 같은 방향으로 크게 움직인 ETF 묶음입니다. ETF 하나에 관한 이야기는 후보가 아니며 ETF 줄의 reason과 '↳' 줄이 맡습니다. symbols는 관련 ETF 종목코드, refs는 관련 근거 번호입니다.
- reviewEtfs(있을 때만 담깁니다)는 같은 날 아침 판이 ETF마다 쓴 방향 예상(morningDirection, morningReason)과 오늘 실제 등락률(actualRate, %)을 코드가 대조해 정한 결과입니다. verdict는 "맞음" 또는 "빗나감"이며 코드가 정한 값입니다.
- 항목 "보유 ETF별 하루 등락"의 entry에 basis가 있으면 그날 일봉을 받지 못해 코드가 장중 시세(price, 받은 시각 receivedAt)와 전일 종가로 계산한 대체값이며, 장 마감 종가 기준 값과 다를 수 있습니다. reviewEtfs의 actualBasis도 같은 뜻입니다. 그 ETF의 등락 숫자를 쓸 때는 대체값임을 함께 밝힙니다."""

POST_CLOSE_RULES = """규칙:
- 원인을 단정하지 않습니다. "~때문에 올랐다"가 아니라 "~가 영향을 줬을 수 있다"처럼 씁니다.
- 근거로 쓰는 ref는 입력에 있는 것만 씁니다. 입력에 없는 ref는 쓰지 않습니다.
- 투자 조언(매수·매도·보유 권유, 가격 전망)을 하지 않습니다.
- 숫자를 새로 계산하지 않습니다. 입력에 있는 값만 씁니다. 자료 없음 ETF(missing)에는 숫자를 쓰지 않습니다.
- 등락률(지수·종목·시세·환율의 등락률과 변동률)은 오르면 +, 내리면 -를 붙여 씁니다(예: +0.93%, -3.12%). 메일은 부호가 붙은 %만 오름·내림 색으로 칠합니다. 금리 수준(연 3.64%)처럼 등락이 아닌 값과 %p 차이에는 부호를 붙이지 않습니다.
- 문장에 미국 종목의 티커(ticker, tickers 칸의 값)를 쓰지 않습니다. 개별 종목을 말해야 하면 "미국 종목"이라고 씁니다.
- summary는 그날 시장 전체 흐름(지수, 환율, 금리)을 한국어 문장 정확히 2개로 요약합니다. 요약은 받는 사람마다 같은 글로 나가므로 특정 ETF나 종목의 이름·종목코드를 쓰지 않고, 근거 번호는 붙이지 않습니다. ETF 이야기는 etfs의 reason에 씁니다.
- etfs는 항목 "보유 ETF별 하루 등락"의 entries에 있는 ETF마다 정확히 하나씩 씁니다. symbol은 그 entry의 symbol 값이고, reason은 그 ETF가 왜 움직였는지 한 문장입니다. 자료 없음 ETF(missing)는 etfs에 넣지 않습니다.
- 미국 자산에 투자하는 ETF(원화로 거래되며, etfInfo의 추종 대상·구성 종목으로 판단합니다)는 담긴 종목 등락과 달러-원 환율 변화를 함께 봅니다. 미국 종목이 올라도 환율이 내리면 원화 가격은 덜 오를 수 있고, 그 반대도 같습니다.
- reason의 refs에는 그 문장의 근거가 된 기사·공시·구성 종목 이슈·미국 지수·환율 번호를 넣습니다. 이 자료 어디에서도 이유를 찾지 못하면 reason을 "받은 자료에서 이유를 찾지 못했습니다."로 한 글자도 바꾸지 않고 쓰고(코드가 이 문장을 세어 결론 줄의 이유를 찾지 못한 ETF 수로 씁니다) refs는 빈 목록으로 두며 weak를 true로 합니다. 그 ETF의 하루 등락 번호를 이유의 근거로 넣지 않습니다.
- 하루 등락이 0.00%인 ETF도 이유를 씁니다. 등락이 없는 것도 오르내리다 제자리가 된 것이므로, 입력에 있는 환율(usdKrw)·금리(기사에 적힌 값)·미국 지수(indexRates) 같은 숫자를 들어 "금리는 N 올랐고 환율은 n 내려 크게 움직이지 않았을 수 있습니다"처럼 씁니다. 입력에 없는 숫자는 쓰지 않고, 들 숫자가 입력에 하나도 없을 때만 위의 "찾지 못했습니다" 문장을 씁니다.
- 환율이나 금리가 어떤 ETF 움직임의 단서이면 reason 문장 안에 끼워 넣지 말고 문장 끝에 "(환율 이슈 참고)", "(금리 이슈 참고)"처럼 괄호로 짧게 붙입니다. 둘 다 단서이면 "(환율·금리 이슈 참고)" 하나로 붙입니다. 예: "담긴 미국 종목의 움직임이 영향을 줬을 수 있습니다(환율 이슈 참고)." 숫자는 되풀이하지 않습니다(위의 0.00% ETF는 숫자를 들어 씁니다).
- fxIssue는 환율 이슈 칸입니다. 환율은 모든 ETF에 영향을 주므로 ETF와 따로 씁니다. 항목 "환율"의 usdKrw(원/달러 값, 전일대비, 등락률)와 환율을 다룬 기사를 근거로 환율이 ETF들에 영향을 줬을 수 있는 점을 한 문장으로 씁니다. 근거 번호는 refs에 넣고 weak·shortfall을 냅니다.
- rateIssue는 금리 이슈 칸입니다. 금리는 모든 ETF에 영향을 주므로 ETF와 따로 씁니다. 입력의 기사 중 금리(기준금리, 국채금리, 시장금리 등)를 다룬 기사를 근거로 한 문장을 쓰고, 금리 숫자는 그 기사에 적힌 것만 씁니다. 금리를 다룬 기사가 없으면 "받은 자료에 금리 관련 기사가 없습니다."로 쓰고 refs는 빈 목록, weak는 true로 합니다. etfs의 reason에서 금리 기사를 인용했거나 "(금리 이슈 참고)"를 붙였다면 rateIssue는 그 기사를 근거로 쓰고 기사가 없다고 쓰지 않습니다.
- ETF·담긴 종목·추종 대상과 관련 없는 기사는 인용하지 않습니다. 다만 etf 칸이 ["*"]뿐인 시장 전체 기사는 ETF별 이유·예상에는 쓰지 않고 환율·금리·밤사이·그 밖의 이슈 같은 시장 전체 칸에만 인용합니다.
- 구성 종목 이슈는 ETF 줄 아래 '↳' 줄에 이미 보이므로 reason에서 그 종목의 이름과 등락률을 되풀이하지 않습니다. 구성 종목 이슈가 이유의 단서면 "담긴 미국 종목의 움직임이 영향을 줬을 수 있다"처럼 짧게 쓰고 그 이슈 번호를 인용합니다. 그 ETF가 etf 목록에 든 항목의 번호만 인용하며, 같은 종목을 담은 다른 ETF도 같은 번호를 인용합니다.
- 항목마다 weak(근거 약함 여부)와 shortfall(부족한 점)을 냅니다. 뒷받침하는 자료가 약하면(범위가 맞지 않거나, 간접 정보뿐이거나, 세부가 자료에 없으면) weak를 true로 하고 shortfall에 어떤 자료가 더 있어야 하는지 한 문장으로 씁니다. 근거가 충분하면 weak를 false로, shortfall을 빈 문자열로 둡니다. shortfall은 찾아야 할 자료를 말할 뿐 원인을 단정하지 않으며 미국 종목의 티커를 쓰지 않습니다.
- reviews는 reviewEtfs의 ETF마다 정확히 하나씩 씁니다. symbol은 그 ETF의 종목코드이고, reason은 아침 예상이 왜 맞았는지 또는 왜 빗나갔는지 이유 한 문장입니다. verdict를 바꾸거나 다시 판정하지 않고, 판정의 이유만 씁니다. 아침 예상의 이유(morningReason)를 그대로 되풀이하지 않고 오늘 받은 기사·환율·지수·미국 종목 같은 자료로 이유를 씁니다. 근거 번호는 reason의 refs에 넣습니다. 이 자료 어디에서도 이유를 찾지 못하면 reason을 "받은 자료에서 이유를 찾지 못했습니다."로 한 글자도 바꾸지 않고 쓰고 refs는 빈 목록으로 두며 weak를 true로 합니다. reviewEtfs가 없으면 reviews는 빈 목록입니다.
- notables는 notableCandidates 중 알릴 만한 것을 0~3개 골라 한 문장씩 씁니다. refs는 후보의 refs 안에서 고르고 weak·shortfall을 냅니다. 알릴 것이 없거나 notableCandidates가 비어 있으면 빈 목록이며, 후보가 없는데 notables를 쓰면 출력이 거부됩니다. notables는 reason과 같은 내용을 되풀이하지 않고 ETF들을 묶어 말합니다.
- summary, reason, notables, shortfall의 모든 문장은 "~습니다"로 끝맺습니다("~했다"처럼 쓰지 않습니다).
- 요약할 근거가 부족하면 insufficientEvidence를 true로 하고 summary, etfs, notables는 빈 목록으로 둡니다.

출력은 다음 JSON 하나만 냅니다:
{"summary":["...","..."],"etfs":[{"symbol":"...","reason":"...","refs":["..."],"weak":false,"shortfall":""}],"notables":[{"statement":"...","refs":["..."],"weak":false,"shortfall":""}],"reviews":[{"symbol":"...","reason":"...","refs":["..."],"weak":false,"shortfall":""}],"fxIssue":{"statement":"...","refs":["..."],"weak":false,"shortfall":""},"rateIssue":{"statement":"...","refs":["..."],"weak":false,"shortfall":""},"insufficientEvidence":false}"""

# Claude가 이유를 찾지 못한 ETF에 쓰는 문장. 지시문과 같아야 하며, 코드가 이 문장으로 결론 줄의 ETF 수를 센다.
NO_REASON_STATEMENT = "받은 자료에서 이유를 찾지 못했습니다."

SYSTEM_PROMPT_POST_CLOSE = READING_GUIDE + POST_CLOSE_GUIDE_EXTRA + SAME_EVENT_GUIDE + "\n\n" + POST_CLOSE_RULES

# 문장 하나를 다시 쓸 때 두 판이 함께 쓰는 출력 형식(points 한 개). 아침 판의 첫 작성은 OUTPUT_SCHEMA_MORNING이다.
OUTPUT_SCHEMA: dict[str, Any] = {
    "type": "object",
    "properties": {
        "points": {
            "type": "array",
            "items": {
                "type": "object",
                "properties": {
                    "statement": {"type": "string"},
                    "refs": {"type": "array", "items": {"type": "string"}},
                    "weak": {"type": "boolean"},
                    "shortfall": {"type": "string"},
                },
                "required": ["statement", "refs", "weak", "shortfall"],
                "additionalProperties": False,
            },
        },
        "insufficientEvidence": {"type": "boolean"},
    },
    "required": ["points", "insufficientEvidence"],
    "additionalProperties": False,
}

_REASONED_ITEM: dict[str, Any] = {
    "refs": {"type": "array", "items": {"type": "string"}},
    "weak": {"type": "boolean"},
    "shortfall": {"type": "string"},
}
_STATEMENT_ITEM: dict[str, Any] = {
    "type": "object",
    "properties": {"statement": {"type": "string"}, **_REASONED_ITEM},
    "required": ["statement", "refs", "weak", "shortfall"],
    "additionalProperties": False,
}
OUTPUT_SCHEMA_POST_CLOSE: dict[str, Any] = {
    "type": "object",
    "properties": {
        "summary": {"type": "array", "items": {"type": "string"}},
        "etfs": {
            "type": "array",
            "items": {
                "type": "object",
                "properties": {"symbol": {"type": "string"}, "reason": {"type": "string"}, **_REASONED_ITEM},
                "required": ["symbol", "reason", "refs", "weak", "shortfall"],
                "additionalProperties": False,
            },
        },
        "notables": {"type": "array", "items": _STATEMENT_ITEM},
        "reviews": {
            "type": "array",
            "items": {
                "type": "object",
                "properties": {"symbol": {"type": "string"}, "reason": {"type": "string"}, **_REASONED_ITEM},
                "required": ["symbol", "reason", "refs", "weak", "shortfall"],
                "additionalProperties": False,
            },
        },
        "fxIssue": _STATEMENT_ITEM,
        "rateIssue": _STATEMENT_ITEM,
        "insufficientEvidence": {"type": "boolean"},
    },
    "required": ["summary", "etfs", "notables", "reviews", "fxIssue", "rateIssue", "insufficientEvidence"],
    "additionalProperties": False,
}


OUTPUT_SCHEMA_MORNING: dict[str, Any] = {
    "type": "object",
    "properties": {
        "points": OUTPUT_SCHEMA["properties"]["points"],
        "etfs": {
            "type": "array",
            "items": {
                "type": "object",
                "properties": {"symbol": {"type": "string"}, "direction": {"type": "string", "enum": list(DIRECTIONS)},
                               "reason": {"type": "string"}, **_REASONED_ITEM},
                "required": ["symbol", "direction", "reason", "refs", "weak", "shortfall"],
                "additionalProperties": False,
            },
        },
        "fxIssue": _STATEMENT_ITEM,
        "rateIssue": _STATEMENT_ITEM,
        "otherIssues": {"type": "array", "items": _STATEMENT_ITEM},
        "krPrevIssue": _STATEMENT_ITEM,
        "insufficientEvidence": {"type": "boolean"},
    },
    "required": ["points", "etfs", "fxIssue", "rateIssue", "otherIssues", "krPrevIssue", "insufficientEvidence"],
    "additionalProperties": False,
}


REWRITE_ADDENDUM_POST_CLOSE = """

다시 쓰기 요청:
- 입력의 rewrite 칸은 근거가 약하다고 한 ETF 이유 한 문장(sentence, symbol은 그 ETF 종목코드)과 그 부족한 점(shortfall)입니다. newRefs는 그 부족한 점을 채우려고 새로 찾아 researchArticles에 담은 기사의 ref입니다. otherSentenceRefs(있을 때만)는 다른 문장이 이미 이유로 인용한 기사 번호이며, 이 문장의 refs에는 넣지 않습니다.
- 이번에는 위의 출력 형식 대신 다음 JSON 하나만 냅니다. points에는 다시 쓴 이유 문장 하나만 담고 다른 문장은 쓰지 않으며, insufficientEvidence는 false로 둡니다.
{"points":[{"statement":"...","refs":["..."],"weak":false,"shortfall":""}],"insufficientEvidence":false}
- 새 기사로 부족한 점이 채워지면 weak를 false로, 그래도 약하면 weak를 true로 하고 shortfall에 아직 부족한 점을 씁니다. 새 기사에 없는 내용은 지어내지 않습니다.
- 새 기사로도 이유를 찾지 못하면 위의 규칙대로 refs를 빈 목록으로 두고 weak를 true로 합니다.
- 새 기사에 sameEventAs가 있거나 새 기사가 같은 사건 묶음(sameEventArticles)의 기사를 가리키면 그 기사들과 함께 읽어 종합하고, 기사끼리 수치·해석이 다르면 위의 규칙대로 양쪽을 쓰고 단정하지 않습니다.
- 근거 번호·단정 금지·티커 금지·구성 종목 이슈 되풀이 금지 같은 위의 규칙은 그대로 지킵니다."""

# 같은 판의 첫 작성·문장 다시 쓰기·마지막 검사가 함께 쓰는 출력 형식. 출력 형식이 호출마다 다르면 지시문 앞부분이 달라져
# 근거 캐시를 서로 읽지 못하므로, 판마다 형식 하나로 맞추고 호출별 모양은 덧붙임이 알린다. 첫 작성의 칸은 그대로 두되
# 다시 쓰기가 내지 않는 칸을 위해 필수는 공통 칸(points가 있으면 insufficientEvidence)만 둔다. 첫 작성에 빠진 칸은 파서가 거른다.
_SHARED_POINT_ITEM: dict[str, Any] = OUTPUT_SCHEMA["properties"]["points"]["items"]


# 마지막 검사의 한 번에 고치기 응답 칸. 이 호출도 같은 형식을 보내야 근거 캐시를 읽는다.
_SHARED_FIXES: dict[str, Any] = {
    "type": "array",
    "items": {
        "type": "object",
        "properties": {"sentenceNo": {"type": "integer"}, "statement": {"type": "string"},
                       "refs": {"type": "array", "items": {"type": "string"}}},
        "required": ["sentenceNo", "statement", "refs"],
        "additionalProperties": False,
    },
}


def _shared_schema(first_write: dict[str, Any]) -> dict[str, Any]:
    return {"type": "object",
            "properties": {**first_write["properties"], "points": {"type": "array", "items": _SHARED_POINT_ITEM},
                           "fixes": _SHARED_FIXES},
            "required": ["insufficientEvidence"], "additionalProperties": False}


SHARED_SCHEMA_MORNING = _shared_schema(OUTPUT_SCHEMA_MORNING)
SHARED_SCHEMA_POST_CLOSE = _shared_schema(OUTPUT_SCHEMA_POST_CLOSE)

REWRITE_ADDENDUM = """

다시 쓰기 요청:
- 입력의 rewrite 칸은 근거가 약하다고 한 문장 하나(sentence)와 그 부족한 점(shortfall)입니다. newRefs는 그 부족한 점을 채우려고 새로 찾아 researchArticles에 담은 기사의 ref입니다. otherSentenceRefs(있을 때만)는 다른 문장이 이미 이유로 인용한 기사 번호이며, 이 문장의 refs에는 넣지 않습니다.
- rewrite의 kind가 "fx"면 환율 이슈 칸, "rate"면 금리 이슈 칸의 문장이며 위의 fxIssue·rateIssue 규칙을 따릅니다(금리 기사가 여전히 없으면 정해진 문장을 쓰고 refs는 빈 목록, weak는 true입니다). kind가 "krPrev"면 전 거래일 한국 증시 칸의 이유 문장이며 위의 krPrevIssue 규칙을 따릅니다. kind가 없으면 밤사이 이슈 문장입니다.
- 위의 출력 형식 대신 다음 JSON 하나만 냅니다. points에는 다시 쓴 문장 하나만 담고 다른 문장은 쓰지 않으며, insufficientEvidence는 false로 둡니다. etfs·fxIssue·rateIssue·otherIssues·krPrevIssue는 쓰지 않습니다.
{"points":[{"statement":"...","refs":["..."],"weak":false,"shortfall":""}],"insufficientEvidence":false}
- 새 기사로 부족한 점이 채워지면 weak를 false로, 그래도 약하면 weak를 true로 하고 shortfall에 아직 부족한 점을 씁니다. 새 기사에 없는 내용은 지어내지 않습니다.
- 새 기사에 sameEventAs가 있거나 새 기사가 같은 사건 묶음(sameEventArticles)의 기사를 가리키면 그 기사들과 함께 읽어 종합하고, 기사끼리 수치·해석이 다르면 위의 규칙대로 양쪽을 쓰고 단정하지 않습니다.
- 근거 번호·단정 금지·ETF 이름 금지 같은 위의 규칙은 그대로 지킵니다."""

# 같은 라운드에서 약한 문장 둘 이상을 한 번에 다시 쓰는 덧붙임. 출력 형식은 위의 판 공통 형식 그대로이고 모양만 알린다.
REWRITE_BATCH_ADDENDUM = """

다시 쓰기 요청(여러 문장):
- 입력의 rewrite.sentences는 근거가 약하다고 한 문장 여러 개입니다. 항목마다 sentenceNo, sentence, 부족한 점(shortfall), 그 부족한 점을 채우려고 새로 찾아 researchArticles에 담은 기사의 ref(newRefs)가 있습니다. symbol이 있으면 그 ETF의 이유 문장입니다. kind가 "fx"면 환율 이슈 칸, "rate"면 금리 이슈 칸, "krPrev"면 전 거래일 한국 증시 칸의 문장이며 위의 fxIssue·rateIssue·krPrevIssue 규칙을 따릅니다(금리 기사가 여전히 없으면 정해진 문장을 쓰고 refs는 빈 목록, weak는 true입니다). symbol과 kind가 모두 없으면 밤사이 이슈 문장입니다. otherSentenceRefs(있을 때만)는 다른 문장이 이미 이유로 인용한 기사 번호이며, 그 문장의 refs에는 넣지 않습니다.
- 이번에는 위의 출력 형식 대신 다음 JSON 하나만 냅니다. points에는 rewrite.sentences와 같은 개수·같은 차례로 다시 쓴 문장을 담고(첫째 항목이 첫째 문장의 결과), 다른 문장은 쓰지 않으며, insufficientEvidence는 false로 둡니다. etfs·fxIssue·rateIssue·otherIssues·krPrevIssue는 쓰지 않습니다.
{"points":[{"statement":"...","refs":["..."],"weak":false,"shortfall":""}],"insufficientEvidence":false}
- 문장마다 그 문장의 newRefs 기사로만 다시 씁니다. 같은 기사를 두 문장의 이유로 쓰지 않습니다. 새 기사로 부족한 점이 채워지면 weak를 false로, 그래도 약하면 weak를 true로 하고 shortfall에 아직 부족한 점을 씁니다. 새 기사에 없는 내용은 지어내지 않습니다.
- ETF 이유, 금리 이슈, 전 거래일 이유 문장은 새 기사로도 이유를 찾지 못하면 위의 규칙대로 refs를 빈 목록으로 두고 weak를 true로 합니다.
- 새 기사에 sameEventAs가 있거나 새 기사가 같은 사건 묶음(sameEventArticles)의 기사를 가리키면 그 기사들과 함께 읽어 종합하고, 기사끼리 수치·해석이 다르면 위의 규칙대로 양쪽을 쓰고 단정하지 않습니다.
- 근거 번호·단정 금지·티커 금지·ETF 이름 금지·구성 종목 이슈 되풀이 금지 같은 위의 규칙은 문장마다 그대로 지킵니다."""
