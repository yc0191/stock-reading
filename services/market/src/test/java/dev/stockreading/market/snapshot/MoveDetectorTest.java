package dev.stockreading.market.snapshot;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.math.BigDecimal;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.util.List;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;

import dev.stockreading.market.MarketProperties;
import dev.stockreading.market.snapshot.Evaluation.Outcome;
import tools.jackson.databind.json.JsonMapper;

class MoveDetectorTest {

    private static final OffsetDateTime NOW = OffsetDateTime.parse("2026-10-20T16:05:00+09:00");

    // 가짜 칸 이름이다. 실제 칸은 application.yml 의 market.first-trade-fields 로 정한다.
    private static final List<String> FIRST_TRADE_FIELDS = List.of("fake.volume", "fake.open");

    private PriceSnapshotRepository repository;
    private MoveDetector detector;

    @BeforeEach
    void setUp() {
        repository = mock(PriceSnapshotRepository.class);
        // 가짜 필드 이름이다. 실제 응답 필드는 사용자가 원문을 보고 정한다.
        // 비교 창 5분, 중 1%, 상 3%로 둔 시험용 값이다. 운영 기본값(10분, 2%, 4%)은 아래 기본값 시험에서 따로 본다.
        detector = detector(5, "1.00", "3.00", List.of("fake.a", "fake.b", "fake.c"));
    }

    private MoveDetector detector(int windowMinutes, String mid, String high, List<String> prevCloseFields) {
        MarketProperties properties = new MarketProperties(
                windowMinutes, LocalTime.of(9, 10), new BigDecimal(mid), new BigDecimal(high), prevCloseFields, List.of(),
                3, new BigDecimal("1.00"), FIRST_TRADE_FIELDS, 30, new BigDecimal("2.00"), 120);
        return new MoveDetector(repository, properties, JsonMapper.builder().build());
    }

    private static PricePoint point(String time, long price) {
        return new PricePoint(OffsetDateTime.parse("2026-10-20T" + time + "+09:00"), price);
    }

    private Evaluation window(long price) {
        return detector.evaluate("TEST01", NOW, price, null);
    }

    // 세 후보 칸이 모두 같은 값인 응답.
    private static String raw(String prevClose) {
        return raw(prevClose, prevClose, prevClose);
    }

    private static String raw(String a, String b, String c) {
        return "{\"fake\":{\"a\":" + a + ",\"b\":" + b + ",\"c\":" + c + "},\"price\":\"1\"}";
    }

    @Test
    void windowQueryAlwaysHasBothBoundsOfTheConfiguredLength() {
        when(repository.findBetween(anyString(), any(), any(), anyList())).thenReturn(List.of());

        window(10_000);

        verify(repository).findBetween("TEST01", NOW.minusMinutes(5), NOW, FIRST_TRADE_FIELDS);
    }

    @Test
    void windowWithoutHistoryIsNotDetectedAndEndsAnyRunningMove() {
        when(repository.findBetween(anyString(), any(), any(), anyList())).thenReturn(List.of());

        assertThat(window(10_000).outcome()).isEqualTo(Outcome.CLEAR);
    }

    @ParameterizedTest(name = "price {0} vs base 10000 -> detected={1}")
    @org.junit.jupiter.params.provider.CsvSource({
            "10099, false",
            "10100, true",
            "9901,  false",
            "9900,  true",
            "10500, true"
    })
    void windowComparesAgainstTheOldestSnapshotAtTheThreshold(long price, boolean detected) {
        when(repository.findBetween(anyString(), any(), any(), anyList())).thenReturn(List.of(point("16:00:00", 10_000)));

        assertThat(window(price).outcome()).isEqualTo(detected ? Outcome.DETECTED : Outcome.CLEAR);
    }

    @Test
    void windowDetectionCarriesBasePriceChangeAndThreshold() {
        when(repository.findBetween(anyString(), any(), any(), anyList())).thenReturn(List.of(point("16:00:00", 10_000)));

        Detection detection = window(9_850).detection();

        assertThat(detection.level()).isEqualTo(MoveLevel.MID);
        assertThat(detection.previousPrice()).isEqualTo(10_000L);
        assertThat(detection.price()).isEqualTo(9_850L);
        assertThat(detection.changePercent()).isEqualByComparingTo("-1.50");
        assertThat(detection.thresholdPercent()).isEqualByComparingTo("1.00");
    }

    @Test
    void windowMoveStartsAtTheLatestSnapshotBelowTheThreshold() {
        when(repository.findBetween(anyString(), any(), any(), anyList())).thenReturn(List.of(
                point("16:00:00", 10_000),
                point("16:01:00", 10_050),
                point("16:02:00", 10_090),   // 0.90% 미만, 가장 최근의 임계값 미만
                point("16:03:00", 10_120),
                point("16:04:00", 10_150)));

        Evaluation evaluation = window(10_200);

        assertThat(evaluation.outcome()).isEqualTo(Outcome.DETECTED);
        assertThat(evaluation.detection().moveStartedAt()).isEqualTo(OffsetDateTime.parse("2026-10-20T16:02:00+09:00"));
    }

    @Test
    void windowMoveStartFallsBackToTheOldestSnapshotWhenNoLaterSnapshotIsBelowTheThreshold() {
        when(repository.findBetween(anyString(), any(), any(), anyList())).thenReturn(List.of(
                point("16:00:00", 10_000),
                point("16:01:00", 10_150),
                point("16:02:00", 10_200)));

        assertThat(window(10_250).detection().moveStartedAt()).isEqualTo(OffsetDateTime.parse("2026-10-20T16:00:00+09:00"));
    }

    @Test
    void windowMoveStartIsTheOldestSnapshotWhenItIsTheOnlyOne() {
        when(repository.findBetween(anyString(), any(), any(), anyList())).thenReturn(List.of(point("16:00:00", 10_000)));

        assertThat(window(10_200).detection().moveStartedAt()).isEqualTo(OffsetDateTime.parse("2026-10-20T16:00:00+09:00"));
    }

    @Test
    void windowWithNonPositiveBaselineCannotBeJudged() {
        when(repository.findBetween(anyString(), any(), any(), anyList())).thenReturn(List.of(point("16:00:00", 0)));

        assertThat(window(10_000).outcome()).isEqualTo(Outcome.UNKNOWN);
    }

    // ---- 오늘 등락률: 감지한 스냅샷 원문의 전일 종가 대비 (#66)

    @Test
    void windowDetectionCarriesTodayChangeAgainstTheRawPrevClose() {
        // 최근 구간에서는 10000 → 10100 (+1.00%)로 올랐지만 전일 종가 10306 대비로는 -2.00%다.
        when(repository.findBetween(anyString(), any(), any(), anyList())).thenReturn(List.of(point("16:00:00", 10_000)));

        Detection detection = detector.evaluate("TEST01", NOW, 10_100, raw("10306")).detection();

        assertThat(detection.changePercent()).isEqualByComparingTo("1.00");
        assertThat(detection.todayChangePercent()).isEqualByComparingTo("-2.00");
    }

    @Test
    void todayChangeIsComputedFromThePrevClosePriceNotCopiedFromARateField() {
        // 원문의 등락률 칸(가짜 이름 fake.rate)은 옮기지 않는다. 다수결로 정한 전일 종가와 현재가로 코드가 계산한다.
        when(repository.findBetween(anyString(), any(), any(), anyList())).thenReturn(List.of(point("16:00:00", 10_000)));
        String rawWithRate = "{\"fake\":{\"a\":10000,\"b\":10000,\"c\":12345,\"rate\":\"-9.99\"},\"price\":\"1\"}";

        Detection detection = detector.evaluate("TEST01", NOW, 10_150, rawWithRate).detection();

        assertThat(detection.todayChangePercent()).isEqualByComparingTo("1.50");
    }

    @Test
    void windowDetectionHasNoTodayChangeWhenThePrevCloseIsUnknown() {
        when(repository.findBetween(anyString(), any(), any(), anyList())).thenReturn(List.of(point("16:00:00", 10_000)));

        assertThat(window(10_200).detection().todayChangePercent()).isNull();
        assertThat(detector.evaluate("TEST01", NOW, 10_200, raw("10000", "10100", "10200")).detection()
                .todayChangePercent()).isNull();
    }

    // ---- 기준값에서 뺄 이력: 첫 체결 전 응답, 연속 확인을 받지 못한 튄 점

    private static PricePoint beforeTrade(String time, long price) {
        return new PricePoint(OffsetDateTime.parse("2026-10-20T" + time + "+09:00"), price, true);
    }

    private void priorRows(PricePoint... points) {
        when(repository.findLatestBetween(anyString(), any(), any(), anyInt(), anyList())).thenReturn(List.of(points));
    }

    @Test
    void rowsBeforeTheFirstTradeAreNotUsedAsTheBaseline() {
        when(repository.findBetween(anyString(), any(), any(), anyList())).thenReturn(List.of(
                beforeTrade("16:00:00", 10_000), beforeTrade("16:00:01", 10_000),
                point("16:00:02", 10_153), point("16:00:03", 10_153), point("16:00:04", 10_153)));

        // 첫 체결 전 값(10000) 기준이면 +1.53%지만 첫 체결 값(10153) 기준이라 변동이 아니다.
        Evaluation evaluation = window(10_156);

        assertThat(evaluation.outcome()).isEqualTo(Outcome.CLEAR);
    }

    @Test
    void historyOfOnlyRowsBeforeTheFirstTradeHasNoBaseline() {
        when(repository.findBetween(anyString(), any(), any(), anyList())).thenReturn(List.of(
                beforeTrade("16:00:00", 10_000), beforeTrade("16:00:01", 10_000)));

        assertThat(window(10_500).outcome()).isEqualTo(Outcome.CLEAR);
    }

    @Test
    void aSpikedOldestRowBetweenDifferentNeighboursIsNotTheBaseline() {
        // 창 앞의 값(10000)과 뒤의 값(10000)이 모두 튄 행(10755)과 다르다.
        priorRows(point("15:59:58", 10_000), point("15:59:59", 10_000));
        when(repository.findBetween(anyString(), any(), any(), anyList())).thenReturn(List.of(
                point("16:00:00", 10_755), point("16:00:01", 10_000), point("16:00:02", 10_000), point("16:00:03", 10_000)));

        Evaluation evaluation = window(10_000);

        assertThat(evaluation.outcome()).isEqualTo(Outcome.CLEAR);
    }

    @Test
    void aSpikeOfTwoRowsIsStillNotTheBaselineButThreeRowsAre() {
        priorRows(point("15:59:58", 10_000), point("15:59:59", 10_000));
        when(repository.findBetween(anyString(), any(), any(), anyList())).thenReturn(List.of(
                point("16:00:00", 10_755), point("16:00:01", 10_755), point("16:00:02", 10_000), point("16:00:03", 10_000)));
        assertThat(window(10_000).outcome()).isEqualTo(Outcome.CLEAR);

        when(repository.findBetween(anyString(), any(), any(), anyList())).thenReturn(List.of(
                point("16:00:00", 10_755), point("16:00:01", 10_755), point("16:00:02", 10_755), point("16:00:03", 10_000)));
        Evaluation evaluation = window(10_000);

        assertThat(evaluation.outcome()).isEqualTo(Outcome.DETECTED);
        assertThat(evaluation.detection().previousPrice()).isEqualTo(10_755L);
    }

    @Test
    void anOldestRowThatContinuesTheValuesBeforeTheWindowIsKept() {
        // 창 앞의 두 행이 같은 값(10000)이라 이 값은 세 건 이어졌다. 가장 오래된 행이 기준이다.
        priorRows(point("15:59:58", 10_000), point("15:59:59", 10_000));
        when(repository.findBetween(anyString(), any(), any(), anyList())).thenReturn(List.of(
                point("16:00:00", 10_000), point("16:00:01", 10_200), point("16:00:02", 10_200), point("16:00:03", 10_200)));

        Evaluation evaluation = window(10_200);

        assertThat(evaluation.outcome()).isEqualTo(Outcome.DETECTED);
        assertThat(evaluation.detection().previousPrice()).isEqualTo(10_000L);
    }

    @Test
    void anOldestRowWithNothingBeforeTheWindowIsKeptBecauseItCannotBeJudged() {
        priorRows();
        when(repository.findBetween(anyString(), any(), any(), anyList())).thenReturn(List.of(
                point("16:00:00", 10_755), point("16:00:01", 10_000), point("16:00:02", 10_000)));

        Evaluation evaluation = window(10_000);

        assertThat(evaluation.outcome()).isEqualTo(Outcome.DETECTED);
        assertThat(evaluation.detection().previousPrice()).isEqualTo(10_755L);
    }

    @Test
    void theValuesBeforeTheWindowAreNotReadWhenTheOldestRowIsAlreadyConfirmed() {
        when(repository.findBetween(anyString(), any(), any(), anyList())).thenReturn(List.of(
                point("16:00:00", 10_000), point("16:00:01", 10_000), point("16:00:02", 10_000), point("16:00:03", 10_300)));

        window(10_300);

        verify(repository, never()).findLatestBetween(anyString(), any(), any(), anyInt(), anyList());
    }

    @Test
    void theValuesBeforeTheWindowAreReadFromTheStartOfTheWindowBackByOneWindowLength() {
        when(repository.findBetween(anyString(), any(), any(), anyList())).thenReturn(List.of(
                point("16:00:00", 10_755), point("16:00:01", 10_000)));
        priorRows();

        window(10_000);

        verify(repository).findLatestBetween("TEST01", NOW.minusMinutes(10), NOW.minusMinutes(5), 2, FIRST_TRADE_FIELDS);
    }

    // ---- 중·상 레벨과 비교 기준 시각(기본값 10분, 2%, 4%, 09:10)

    private static OffsetDateTime at(String time) {
        return OffsetDateTime.parse("2026-10-20T" + time + "+09:00");
    }

    private MoveDetector defaults() {
        return detector(10, "2.00", "4.00", List.of("fake.a", "fake.b", "fake.c"));
    }

    @ParameterizedTest(name = "price {0} vs base 10000 -> {1}")
    @org.junit.jupiter.params.provider.CsvSource({
            "10199, CLEAR, ",
            "10200, DETECTED, MID",
            "10399, DETECTED, MID",
            "10400, DETECTED, HIGH",
            "9801,  CLEAR, ",
            "9800,  DETECTED, MID",
            "9601,  DETECTED, MID",
            "9600,  DETECTED, HIGH"
    })
    void levelIsMidFromTwoPercentAndHighFromFourPercentInBothDirections(long price, Outcome outcome, MoveLevel level) {
        when(repository.findBetween(anyString(), any(), any(), anyList())).thenReturn(List.of(point("15:55:00", 10_000)));

        Evaluation evaluation = defaults().evaluate("TEST01", NOW, price, null);

        assertThat(evaluation.outcome()).isEqualTo(outcome);
        if (level != null) {
            assertThat(evaluation.detection().level()).isEqualTo(level);
            assertThat(evaluation.detection().thresholdPercent())
                    .isEqualByComparingTo(level == MoveLevel.HIGH ? "4.00" : "2.00");
        }
    }

    @Test
    void theComparisonLooksBackTenMinutesByDefault() {
        when(repository.findBetween(anyString(), any(), any(), anyList())).thenReturn(List.of());

        defaults().evaluate("TEST01", NOW, 10_000, null);

        verify(repository).findBetween("TEST01", NOW.minusMinutes(10), NOW, FIRST_TRADE_FIELDS);
    }

    @Test
    void nothingIsJudgedBeforeTheBaselineStartTime() {
        Evaluation evaluation = defaults().evaluate("TEST01", at("09:09:59"), 10_500, null);

        assertThat(evaluation.outcome()).isEqualTo(Outcome.CLEAR);
        verify(repository, never()).findBetween(anyString(), any(), any(), anyList());
    }

    @Test
    void whenTenMinutesAgoIsBeforeTheBaselineStartTimeTheEarliestRowAfterItIsTheBaseline() {
        // 09:05의 90원은 기준이 아니고, 09:10 이후 첫 시세 100원과 비교한다. 조회도 09:10부터만 한다.
        when(repository.findBetween(anyString(), any(), any(), anyList())).thenReturn(List.of(point("09:11:00", 10_000)));

        Evaluation high = defaults().evaluate("TEST01", at("09:15:00"), 10_400, null);
        Evaluation mid = defaults().evaluate("TEST01", at("09:15:00"), 10_200, null);

        verify(repository, org.mockito.Mockito.times(2)).findBetween("TEST01", at("09:10:00"), at("09:15:00"), FIRST_TRADE_FIELDS);
        assertThat(high.detection().level()).isEqualTo(MoveLevel.HIGH);
        assertThat(high.detection().previousPrice()).isEqualTo(10_000L);
        assertThat(mid.detection().level()).isEqualTo(MoveLevel.MID);
    }

    @Test
    void aPriceBeforeTheBaselineStartTimeIsNeverTheBaseline() {
        // 09:05에 100원이던 종목이 09:15 이후 105원으로 이어져도, 09:10 이후 시세끼리 비교하므로 변동이 아니다.
        when(repository.findBetween(anyString(), any(), any(), anyList())).thenReturn(List.of(
                point("09:12:00", 10_500), point("09:13:00", 10_500), point("09:14:00", 10_500)));

        assertThat(defaults().evaluate("TEST01", at("09:15:00"), 10_500, null).outcome()).isEqualTo(Outcome.CLEAR);
    }

    @Test
    void fromTenMinutesPastTheBaselineStartTimeTheWindowIsTheFullTenMinutes() {
        when(repository.findBetween(anyString(), any(), any(), anyList())).thenReturn(List.of());

        defaults().evaluate("TEST01", at("09:20:00"), 10_000, null);
        defaults().evaluate("TEST01", at("09:25:00"), 10_000, null);

        verify(repository).findBetween("TEST01", at("09:10:00"), at("09:20:00"), FIRST_TRADE_FIELDS);
        verify(repository).findBetween("TEST01", at("09:15:00"), at("09:25:00"), FIRST_TRADE_FIELDS);
    }

    @Test
    void rowsBeforeTheBaselineStartTimeAreNotReadAsTheValuesBeforeTheWindow() {
        // 창이 09:10에 잘려 있으면 그 앞 값은 없다. 맨 앞 행은 튄 점인지 알 수 없어 그대로 기준이 된다.
        when(repository.findBetween(anyString(), any(), any(), anyList())).thenReturn(List.of(
                point("09:11:00", 10_755), point("09:12:00", 10_000), point("09:13:00", 10_000)));

        Evaluation evaluation = defaults().evaluate("TEST01", at("09:15:00"), 10_000, null);

        assertThat(evaluation.detection().previousPrice()).isEqualTo(10_755L);
        verify(repository, never()).findLatestBetween(anyString(), any(), any(), anyInt(), anyList());
    }

    @Test
    void theValuesBeforeTheWindowAreReadOnlyDownToTheBaselineStartTime() {
        when(repository.findBetween(anyString(), any(), any(), anyList())).thenReturn(List.of(
                point("09:12:00", 10_755), point("09:13:00", 10_000)));
        priorRows();

        defaults().evaluate("TEST01", at("09:22:00"), 10_000, null);

        verify(repository).findLatestBetween("TEST01", at("09:10:00"), at("09:12:00"), 2, FIRST_TRADE_FIELDS);
    }

    @Test
    void emptyPrevCloseFieldsOnlyDropTheTodayChangeNotTheDetection() {
        MoveDetector off = detector(5, "1.00", "3.00", List.of());
        when(repository.findBetween(anyString(), any(), any(), anyList())).thenReturn(List.of(point("16:00:00", 10_000)));

        Evaluation evaluation = off.evaluate("TEST01", NOW, 10_400, raw("10000"));

        assertThat(evaluation.outcome()).isEqualTo(Outcome.DETECTED);
        assertThat(evaluation.detection().level()).isEqualTo(MoveLevel.HIGH);
        assertThat(evaluation.detection().todayChangePercent()).isNull();
    }

    @Test
    void aMoveOnlyAgainstThePreviousCloseIsNotDetected() {
        // 전날 마감가(10000) 대비 +10%여도 최근 구간이 제자리면 감지하지 않는다.
        when(repository.findBetween(anyString(), any(), any(), anyList())).thenReturn(List.of(point("16:00:00", 11_000)));

        Evaluation evaluation = detector.evaluate("TEST01", NOW, 11_000, raw("10000"));

        assertThat(evaluation.outcome()).isEqualTo(Outcome.CLEAR);
    }

    // ---- 오늘 등락률에 쓰는 전일 종가: 후보 칸의 다수결

    // 같은 값이 두 칸 이상이면 그 값을 쓰고, 아니면 오늘 등락률을 싣지 않는다.
    static java.util.stream.Stream<Object[]> votes() {
        return java.util.stream.Stream.of(
                new Object[] {"세 칸이 같음", raw("10000", "10000", "10000"), 10_000L},
                new Object[] {"첫 칸만 다름", raw("12345", "10000", "10000"), 10_000L},
                new Object[] {"가운데 칸만 다름", raw("10000", "12345", "10000"), 10_000L},
                new Object[] {"끝 칸만 다름", raw("10000", "10000", "12345"), 10_000L},
                new Object[] {"한 칸이 비고 나머지 둘이 같음", raw("null", "10000", "10000"), 10_000L},
                new Object[] {"한 칸이 숫자가 아니고 나머지 둘이 같음", raw("10000", "\"abc\"", "10000"), 10_000L},
                new Object[] {"공백 붙은 문자열과 숫자가 같은 값", raw("\"  10000\"", "10000", "9999"), 10_000L},
                new Object[] {"표기가 다른 같은 값", raw("\"10000.0\"", "10000", "9999"), 10_000L},
                new Object[] {"세 칸이 모두 다름", raw("10000", "10100", "10200"), null},
                new Object[] {"한 칸이 비고 나머지 둘이 다름", raw("null", "10000", "10100"), null},
                new Object[] {"두 칸이 비고 한 칸만 있음", raw("null", "null", "10000"), null},
                new Object[] {"두 칸이 숫자가 아니고 한 칸만 있음", raw("\"x\"", "10000", "\"y\""), null},
                new Object[] {"칸이 모두 0", raw("0", "0", "0"), null},
                new Object[] {"칸이 모두 음수", raw("-5", "-5", "-5"), null},
                new Object[] {"칸이 모두 소수", raw("10000.5", "10000.5", "10000.5"), null},
                new Object[] {"JSON이 아닌 응답", "<html>error</html>", null},
                new Object[] {"빈 응답", "", null},
                new Object[] {"응답 없음", null, null});
    }

    @ParameterizedTest(name = "{0}")
    @org.junit.jupiter.params.provider.MethodSource("votes")
    void todayChangeUsesTheMajorityOfTheThreePrevCloseFieldsAndNeverBlocksTheDetection(String name, String raw, Long prevClose) {
        when(repository.findBetween(anyString(), any(), any(), anyList())).thenReturn(List.of(point("16:00:00", 10_000)));

        Evaluation evaluation = detector.evaluate("TEST01", NOW, 10_400, raw);

        assertThat(evaluation.outcome()).isEqualTo(Outcome.DETECTED);
        if (prevClose == null) {
            assertThat(evaluation.detection().todayChangePercent()).isNull();
        } else {
            assertThat(evaluation.detection().todayChangePercent())
                    .isEqualByComparingTo(ChangeRate.percent(prevClose, 10_400));
        }
    }
}
