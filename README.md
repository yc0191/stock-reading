# stock-reading

관심 ETF가 움직인 **이유**를 근거와 함께 메일로 알려 주는 서비스입니다.
Kafka 기반 이벤트 구동 MSA와 근거를 인용하는 LLM 브리핑을 직접 설계하고 구현했습니다.

> **상태:** 운영 중. 장중 급변동 메일과 하루 두 번(아침 판·마감 후 판) 데일리 브리핑을 실제 시세·뉴스로 보냅니다.

## 무엇을 해결하나

ETF가 크게 움직이면 '얼마나'는 바로 보이지만, 그 안의 구성 종목과 시장 흐름이 어떻게 움직였고 왜 그랬는지는 알기 어렵습니다.
이 서비스는 변동 직전에 나온 기사·공시·시장 지표를 구성 종목까지 모아 이유를 정리하고, 문장마다 출처를 붙여 메일로 보냅니다.

<p align="center">
  <img alt="마감 후 판 메일 예시(가짜 값): 결론, 그날 한국 증시, 요약, 눈에 띄는 점(업종 흐름), 환율·금리 이슈, 하루 등락 차트, 오늘 장중 흐름 그래프, ETF별 이유와 구성 종목 등락, 아침 예상 대조, 그날 급변동" src="docs/images/mail-post-close.png" width="640">
  <br><sub>마감 후 판 메일 예시(출처 목록은 생략). 실제 작성 코드에 가짜 값(샘플 ETF, TEST 코드)을 넣어 만들었습니다.</sub>
</p>

## 구성

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/images/architecture-dark.svg">
  <img alt="위에 수집기·발송기, 가운데 Kafka, 아래에 시세처리기·브리핑·뉴스처리기를 둔 구성도. 실선은 Kafka 이벤트(시세·지수·환율→급변동→브리핑→발송기, 판 자료 수집 끝→브리핑, 기사→뉴스처리기→저장 끝→브리핑, 구성 종목→시세처리기, 판 자료 수집 끝→확인기), 점선은 브리핑이 시세처리기·뉴스처리기에 직접 묻는 내부 조회(HTTP). 수집기는 Redis를 뉴스 검색 캐시로 쓰고, 확인기는 DB를 읽어 판정 결과를 S3와 GitHub Actions로 보낸다" src="docs/images/architecture-light.svg">
</picture>

서비스끼리 일어난 일은 Kafka 이벤트로 알리고, 브리핑이 근거 자료를 물을 때는 시세처리기·뉴스처리기의 내부 조회 API(서버 밖으로 열지 않음)를 직접 부릅니다. 각 서비스는 PostgreSQL에서 자기 스키마를 씁니다.

1. **수집:** 수집기가 시세(1초)와 뉴스·공시·지수·환율을 받아 이벤트로 냅니다.
2. **감지:** 시세처리기가 10분 전 대비 변동률로 급변동을 찾아 중·상 두 레벨로 나눕니다.
3. **근거:** 브리핑이 자료마다 정한 시간 범위 안의 것만 모아 번호를 붙이고, 근거가 약한 문장은 다시 검색합니다.
4. **작성·검증:** LLM은 문장만 쓰고, 숫자 계산과 인용 번호(ETF 문장은 그 ETF의 근거만) 검사는 코드가 합니다. 보내기 전에 메일 전체를 한 번 더 검토합니다.
5. **발송:** 멤버마다 자기 ETF만 담은 메일을 보냅니다. 급변동은 상만 메일로 보냅니다.

### 배포

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/images/deploy-dark.svg">
  <img alt="배포 구성도: GitHub Actions가 main 머지 때 이미지를 ECR에 올리고 대기 버전을 기록하면, 서비스 서버가 매일 07:00 이미지를 받아 다시 띄운다. 데이터 서버는 Kafka와 PostgreSQL을 돌리고 매주 S3에 백업한다. 확인기는 판정 결과 파일을 S3에 올리고 GitHub Actions를 불러 이슈에 판정을 남긴다. 서버는 들어오는 연결을 받지 않는다" src="docs/images/deploy-light.svg">
</picture>

서버 두 대를 Docker Compose로 돌립니다. main에 머지하면 이미지가 만들어지고, 서비스 서버가 다음 07:00에 스스로 받아 와 바꿉니다. 이유는 [ADR-013](docs/adr/013-lightsail-compose-deploy.md), 절차는 [`infra/deploy/`](infra/deploy/README.md)에 있습니다.

## 기술 스택

| 영역 | 선택 |
|---|---|
| Architecture | EDA 기반 MSA, 서비스 간 계약은 JSON Schema |
| Backend | Java 21 · Spring Boot 4, Python 3.13 |
| Messaging | Apache Kafka 4 (KRaft), 근거 조회는 내부 REST |
| Data | PostgreSQL 17, Redis 8 (cache) |
| LLM | Claude API |
| Infra | AWS (Lightsail · ECR · S3 · SSM Parameter Store), Terraform (IaC), Docker Compose |
| CI/CD | GitHub Actions, 배포는 서버 pull 방식 |

## 다음 과제

- 근거 검색 개선 (벡터 검색)
- 개인화 서비스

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
