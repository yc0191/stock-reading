# stock-reading

관심 ETF가 움직인 **이유**를 근거와 함께 메일로 알려 주는 서비스입니다.
Kafka 기반 이벤트 구동 MSA와 근거를 인용하는 LLM 브리핑을 직접 설계하고 구현했습니다.

> **상태:** 운영 중. 장중 급변동 메일과 하루 두 번(아침 판·마감 후 판) 데일리 브리핑을 실제 시세·뉴스로 보냅니다.

## 무엇을 해결하나

ETF가 크게 움직이면 '얼마나'는 바로 보이지만, 그 안의 구성 종목과 시장 흐름이 어떻게 움직였고 왜 그랬는지는 알기 어렵습니다.
이 서비스는 변동 직전에 나온 기사·공시·시장 지표를 구성 종목까지 모아 이유를 정리하고, 문장마다 출처를 붙여 메일로 보냅니다.

<p align="center">
  <img alt="마감 후 판 메일 예시(가짜 값): 결론, 그날 한국 증시, 요약, 눈에 띄는 점(업종 흐름), 환율·금리 이슈, 하루 등락 차트, 오늘 장중 흐름 그래프, ETF별 이유와 구성 종목 등락, 아침 예상 대조, 그날 급변동" src="docs/images/mail-post-close.png" width="640">
  <br><sub>마감 후 판 메일 예시(출처 목록은 생략). 실제 작성 코드에 가짜 값(TEST 종목)을 넣어 만들었습니다.</sub>
</p>

## 구성

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/images/architecture-dark.svg">
  <img alt="위에 수집기·발송기, 가운데 Kafka, 아래에 시세처리기·브리핑·뉴스처리기를 둔 구성도. 실선은 Kafka 이벤트(시세·지수·환율→급변동→브리핑→발송기, 판 자료 수집 끝→브리핑, 기사→뉴스처리기→저장 끝→브리핑, 구성 종목→시세처리기), 점선은 브리핑이 시세처리기·뉴스처리기에 직접 묻는 내부 조회(HTTP)" src="docs/images/architecture-light.svg">
</picture>

서비스끼리 일어난 일은 Kafka 이벤트로 알리고, 브리핑이 근거 자료를 물을 때는 시세처리기·뉴스처리기의 내부 조회 API(서버 밖으로 열지 않음)를 직접 부릅니다. 각 서비스는 PostgreSQL에서 자기 스키마를 씁니다. 종목·멤버 같은 업무 데이터는 DB 표가 원본이고, 필요한 서비스만 읽기 전용으로 읽습니다.

### 배포

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/images/deploy-dark.svg">
  <img alt="배포 구성도: GitHub Actions가 main 머지 때 이미지를 ECR에 올리고 대기 버전을 기록하면, 서비스 서버가 매일 07:00 이미지를 받아 다시 띄운다. 데이터 서버는 Kafka와 PostgreSQL을 돌리고 매주 S3에 백업한다. 서버는 들어오는 연결을 받지 않는다" src="docs/images/deploy-light.svg">
</picture>

서버 두 대를 Docker Compose로 돌립니다. main에 머지하면 이미지가 만들어지고, 서비스 서버가 다음 07:00에 스스로 받아 와 바꿉니다. 급한 수정은 버튼으로 앞당기되 장중에는 적용하지 않습니다. 이유는 [ADR-013](docs/adr/013-lightsail-compose-deploy.md), 절차는 [`infra/deploy/`](infra/deploy/README.md)에 있습니다.

## 어떻게 동작하나

1. **수집:** 수집기가 1초마다 시세를, 주기마다 뉴스·공시·지수·환율을 받아 이벤트로 냅니다. 데일리 판 자료는 실패한 조회만 몇 분 간격으로 다시 받은 뒤 "판 자료 수집 끝"을 알립니다.
2. **감지:** 시세처리기가 급변동을 10분 전 가격 대비 변동 하나로 찾아 두 레벨로 나눕니다. 2% 이상 4% 미만은 중, 4% 이상은 상입니다. 중은 같은 종목을 일정 시간 다시 알리지 않고, 상은 같은 종목에 2시간에 한 번만 냅니다.
3. **근거 모으기:** 브리핑이 변동 직전부터 정해 둔 짧은 시간 뒤까지의 기사·시세와, 변동 전에 나온 공시·배경 자료만 모읍니다(범위는 `services/briefing/src/briefing/config.py`). 근거가 약한 문장은 검색어를 만들어 다시 찾습니다. 같은 사건을 다룬 기사는 묶어서 함께 읽게 합니다.
4. **작성·검증:** LLM은 문장만 쓰고, 숫자 계산과 인용한 근거 번호 검사는 코드가 합니다. 보내기 전에 메일 전체를 한 번 더 검토해 어긋나거나 겹치는 문장을 고칩니다.
5. **발송:** 멤버마다 자기 ETF만 담은 메일을 보냅니다. 아침 판은 전 거래일 코스피·코스닥 마감과 그 이유, 밤사이 이슈·환율·금리와 내 ETF의 개장 흐름·예상, 전 거래일 급변동을, 마감 후 판은 그날 등락의 이유와 아침 예상 대조를 담습니다. 급변동은 상만 메일로 보냅니다. 원인 3개까지(원인마다 두 문장 안팎), 그날 앞선 급변동의 '오늘 흐름', 장중 가격 차트, 맨 아래 한 번의 근거 목록을 글자판과 HTML로 담습니다. 중은 LLM·메일 없이 대표 기사만 기록해 마감 후 판의 '그날 급변동'과 다음 날 아침 판의 '전 거래일 급변동'에 보입니다. 인용할 근거가 없으면 급변동 메일은 보내지 않습니다.
6. **추적:** 작업마다 단계별 실행 기록을 남기고, 이벤트와 내부 조회에 같은 추적 ID를 붙여 어느 단계·어느 호출에서 실패했는지 찾을 수 있게 합니다.

<details>
<summary>급변동 한 건의 순서</summary>

```mermaid
sequenceDiagram
    participant C as 수집기
    participant M as 시세처리기
    participant B as 브리핑
    participant N as 뉴스처리기
    participant L as Claude API
    participant S as 발송기
    C->>M: 시세 (market.snapshot)
    M->>B: 급변동 (market.move)
    C->>N: 기사 (news.collected), 수집 완료 (collection.completed)
    N->>B: 기사 저장 끝 (news.stored)
    B->>M: 시세 이력·장중 차트용 시세·배경 자료 조회 (내부 HTTP)
    M-->>B: 응답
    B->>N: 변동 시각 전후 기사·공시 조회 (내부 HTTP, 기사는 한 번)
    N-->>B: 응답
    B->>L: 근거 번호를 붙인 자료로 문장 요청
    L-->>B: 문장 (코드가 근거 번호 검사)
    opt 근거가 약한 문장
        B->>C: 다시 검색 (news.research.requested)
        C->>N: 찾은 기사
        N->>B: 저장 끝 (news.stored)
        B->>N: 한 번 조회 후 그 문장만 다시 씀
    end
    B->>B: 보내기 전 전체 검사, 차트 그림과 HTML 만들기
    B->>S: 브리핑 (briefing.generated, 글자판·html·images)
    S->>S: 멤버별 메일 발송
```

</details>

<details>
<summary>마감 후 판 한 번의 순서</summary>

```mermaid
sequenceDiagram
    participant C as 수집기
    participant M as 시세처리기
    participant B as 브리핑
    participant N as 뉴스처리기
    participant L as Claude API
    participant S as 발송기
    C->>C: 장 마감 뒤 일봉·지수·환율·시장종합 조회
    opt 실패한 조회
        C->>C: 몇 분 간격으로 다시 조회
    end
    C->>B: 판 자료 수집 끝 (daily.collection.completed)
    B->>M: 하루 등락·장중 흐름·6개월 종가·배경 자료 조회 (내부 HTTP)
    M-->>B: 응답 (일봉이 없으면 장중 시세 대체값)
    B->>N: 판 범위 안 기사·공시 조회 (내부 HTTP)
    N-->>B: 응답
    B->>L: 근거 번호를 붙인 자료로 이유 문장 요청
    L-->>B: 문장 (코드가 근거 번호 검사, 아침 예상 채점은 코드가)
    opt 근거가 약한 칸 (ETF 이유·환율·금리 등)
        B->>C: 다시 검색 (news.research.requested)
        C->>N: 찾은 기사
        N->>B: 저장 끝 (news.stored)
        B->>N: 한 번 조회 후 그 칸만 다시 씀
    end
    B->>B: 보내기 전 전체 검사, 차트·흐름 그래프와 HTML 만들기
    B->>S: 멤버별 판 (briefing.daily.generated, 글자판·html·images)
    S->>S: 멤버별 메일 발송
```

</details>

## 설계 원칙

- **근거의 시간 범위를 지킨다:** 자료마다 변동 시각 기준의 범위를 정해 그 밖의 자료로 변동을 설명하지 않습니다(범위는 `services/briefing/src/briefing/config.py`, 검증은 테스트).
- **계약은 스키마 파일:** 서비스 간 이벤트와 내부 조회 API의 본문은 언어 중립 JSON Schema(`contracts/events/`)로 정하고 계약 테스트로 지킵니다.
- **안전한 기본값:** 발송은 기본 드라이런, 이벤트는 `eventId`로 멱등 처리, 외부 접속은 받지 않습니다.
- **운영 문제는 판정 기준부터:** 고친 것이 효과가 있었는지 판단할 기준을 측정 전에 정해 두고, 운영 결과로 판정합니다. 지표를 SQL로 잴 수 있으면 서버의 확인기가 저장소 기준 파일로 날마다 재고, GitHub Actions가 결과를 이슈 댓글과 라벨로 전달합니다. 이슈를 닫는 것은 사람입니다([`docs/incidents/`](docs/incidents/README.md), [ADR-014](docs/adr/014-ops-checker.md)).

## 기술 스택

| 영역 | 선택 |
|---|---|
| 서비스 | Java 21 · Spring Boot, 브리핑은 Python |
| 서비스 간 통신 | 일어난 일 알리기는 Apache Kafka (KRaft), 근거 조회는 내부 HTTP |
| 저장소 | PostgreSQL, 잃어도 되는 캐시는 Redis |
| 리포트 작성 | Claude API |
| 배포 | AWS Lightsail · ECR · Terraform · Docker Compose |
| CI/CD | GitHub Actions (테스트, 이미지 빌드), 적용은 서버가 정해진 시각에 스스로 함 |

## 로드맵

- [x] 실제 시세·뉴스·미국 공시 연동
- [x] 급변동 근거 브리핑과 근거 재검색
- [x] 데일리 브리핑 (아침 예상 → 마감 후 대조)
- [x] 클라우드 배포와 CI/CD
- [x] 근거 조회를 Kafka 요청·응답에서 내부 HTTP로 정리, 단계별 실행 기록
- [x] 운영 문제 해결 여부 자동 판정
- [ ] 근거 검색 개선 (벡터 검색)
- [ ] 개인화 서비스

## 더 보기

- 로컬 실행: [`docs/dev/README.md`](docs/dev/README.md)
- 기능별 테스트: [`docs/test-map/`](docs/test-map/README.md)
- 설계 결정: [`docs/adr/`](docs/adr/README.md)
- 운영 문제 기록: [`docs/incidents/`](docs/incidents/README.md)
- 배경: [`docs/background.md`](docs/background.md)
- 버전별 변경: [Releases](../../releases)

<sub><a href="docs/hypotheses/README.md">검증한 가설</a>:
<!-- hypotheses:start -->
아직 공개할 가설이 없습니다.
<!-- hypotheses:end -->
</sub>

코드는 읽기용으로 공개합니다. 라이선스를 두지 않으므로 재사용은 허가하지 않습니다.
