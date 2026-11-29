package dev.stockreading.market;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;

import org.junit.jupiter.api.Test;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.test.context.ConfigDataApplicationContextInitializer;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Configuration;

import dev.stockreading.market.context.ContextProperties;
import dev.stockreading.market.context.DailyProperties;

/** application.yml 의 기본값이 문서와 같은지, 환경변수 이름이 실제로 설정에 묶이는지 확인한다. */
class MarketPropertiesDefaultsTest {

    @Configuration
    @EnableConfigurationProperties({MarketProperties.class, DailyProperties.class, ContextProperties.class})
    static class Wiring {
    }

    @Test
    void dailyChartLimitsMatchTheDocumentedValues() {
        runner().run(context -> {
            assertThat(context).hasNotFailed();
            DailyProperties daily = context.getBean(DailyProperties.class);
            assertThat(daily.openFlowMaxWindow()).isEqualTo(Duration.ofMinutes(30));
            // 마감 후 판(한도 17:30)도 09:00부터 읽고, 정규장 391분이 다 들어가야 한다.
            assertThat(daily.intradayMaxWindow()).isEqualTo(Duration.ofHours(9));
            assertThat(daily.intradayMaxPoints()).isEqualTo(420);
            assertThat(daily.dailyClosesMax()).isEqualTo(130);
            assertThat(daily.dailyClosesLookback()).isEqualTo(Duration.ofDays(200));
            // 원문 한 건이 약 6개월을 덮으므로 최근 몇 건만 읽는다.
            assertThat(daily.dailyClosesMaxResponses()).isEqualTo(7);
            // 급변동 배경의 국내 일봉은 최근 30일자만 남겨 원문 크기 상한 안에 둔다.
            assertThat(context.getBean(ContextProperties.class).dailyPriceRecords()).isEqualTo(30);
        });
    }

    private ApplicationContextRunner runner() {
        return new ApplicationContextRunner()
                .withInitializer(new ConfigDataApplicationContextInitializer())
                .withUserConfiguration(Wiring.class);
    }

    @Test
    void defaultsMatchTheDocumentedValues() {
        runner().run(context -> {
            assertThat(context).hasNotFailed();
            MarketProperties properties = context.getBean(MarketProperties.class);
            // 지금 가격 vs 10분 전 가격: 2% 이상 4% 미만이면 중, 4% 이상이면 상. 기준 시세는 그날 09:10 이후 것만 쓴다.
            assertThat(properties.windowMinutes()).isEqualTo(10);
            assertThat(properties.windowMidThresholdPercent()).isEqualByComparingTo("2.00");
            assertThat(properties.windowHighThresholdPercent()).isEqualByComparingTo("4.00");
            assertThat(properties.baselineStartTime()).isEqualTo(java.time.LocalTime.of(9, 10));
            // 전일 종가 칸은 감지가 아니라 오늘 등락률·데일리 하루 등락 대체값용이다. 칸 하나가 하루 안에서 깨져 오는 경우가
            // 있어(2026-11-04 확인) 후보 세 칸의 다수결로 쓴다.
            assertThat(properties.prevCloseFields())
                    .containsExactly("dataBody.bdy_cls_prc", "dataBody.sprc", "dataBody.krx_bdy_clpr");
            assertThat(properties.openPriceFields()).containsExactly("dataBody.opn_prc");
            assertThat(properties.confirmCount()).isEqualTo(3);
            assertThat(properties.confirmSpreadPercent()).isEqualByComparingTo("1.00");
            // 첫 체결 전에는 누적 거래량과 시가가 모두 0으로 온다(2026-11-11 확인).
            assertThat(properties.firstTradeFields()).containsExactly("dataBody.acml_vlm", "dataBody.opn_prc");
            assertThat(properties.republishIntervalMinutes()).isEqualTo(120);
            assertThat(properties.republishExceptionPercent()).isEqualByComparingTo("3.00");
            // 상은 같은 종목 2시간에 한 번. 중 간격과 따로 센다.
            assertThat(properties.highRepublishIntervalMinutes()).isEqualTo(120);
        });
    }

    @Test
    void firstTradeFieldsAreReadFromTheEnvironmentVariableNameAndCanBeEmptied() {
        runner().withPropertyValues("MARKET_FIRST_TRADE_FIELDS=other.a,other.b").run(context ->
                assertThat(context.getBean(MarketProperties.class).firstTradeFields()).containsExactly("other.a", "other.b"));
        runner().withPropertyValues("MARKET_FIRST_TRADE_FIELDS=").run(context ->
                assertThat(context.getBean(MarketProperties.class).firstTradeFields()).isEmpty());
    }

    @Test
    void prevCloseFieldsAreReadFromTheEnvironmentVariableName() {
        runner().withPropertyValues("MARKET_PREV_CLOSE_FIELDS=other.a,other.b").run(context ->
                assertThat(context.getBean(MarketProperties.class).prevCloseFields()).containsExactly("other.a", "other.b"));
    }

    @Test
    void openPriceFieldsAreReadFromTheEnvironmentVariableName() {
        runner().withPropertyValues("MARKET_OPEN_PRICE_FIELDS=other.open").run(context ->
                assertThat(context.getBean(MarketProperties.class).openPriceFields()).containsExactly("other.open"));
    }
}
