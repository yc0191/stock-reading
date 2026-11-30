package dev.stockreading.market.snapshot;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.test.context.ConfigDataApplicationContextInitializer;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Configuration;

import dev.stockreading.market.MarketProperties;

/**
 * 운영에서 본 가짜 급변동·중복 발행의 모양을 가짜 종목과 가짜 값으로 만들어, 기본 설정(application.yml: 10분, 중 2%, 상 4%,
 * 09:10 이후 기준)으로 실제 MoveDetector·MoveTracker 에 받은 순서대로 넣고 레벨별 market.move 건수를 센다.
 * 환경변수 없이 항상 돈다. 한 줄은 1초 현재가 한 건이고, 시각은 가짜 날짜의 09:00:00부터 초 단위로 센다.
 * seg 의 초는 09:25(OFFSET)부터 센다. 비교 기준 시각(09:10) 규칙은 OFFSET 없는 줄로 따로 본다.
 */
class MoveReplayScenarioTest {

    private static final OffsetDateTime DAY0 = OffsetDateTime.parse("2026-01-05T09:00:00+09:00");

    @Configuration
    @EnableConfigurationProperties(MarketProperties.class)
    static class Wiring {
    }

    /** 한 구간의 1초 행들. 전일 종가 후보 칸은 세 칸 모두 prevClose, 시가와 누적 거래량은 원문 칸에 그대로 넣는다. */
    private record Seg(int from, int to, long price, long prevClose, long open, long volume) {
    }

    // 기준 시각(09:10) 규칙이 시험 값에 끼지 않도록 모든 구간을 09:25 이후로 민다.
    private static final int OFFSET = 1_500;

    private static Seg seg(int from, int to, long price, long prevClose, long open, long volume) {
        return new Seg(from + OFFSET, to + OFFSET, price, prevClose, open, volume);
    }

    private static List<String> rows(String symbol, Seg... segs) {
        List<String> lines = new ArrayList<>();
        for (Seg seg : segs) {
            for (int s = seg.from(); s <= seg.to(); s++) {
                lines.add(line(symbol, s, seg.price(), seg.prevClose(), seg.prevClose(), seg.prevClose(), seg.open(), seg.volume()));
            }
        }
        return lines;
    }

    // 재생은 eventId 를 쓰지 않아 초를 번호로 쓴다.
    private static String line(String symbol, int second, long price, long pc1, long pc2, long pc3, long open, long volume) {
        String raw = "{\"dataBody\":{\"now_prc\":\"" + price + "\",\"bdy_cls_prc\":\"" + pc1 + "\",\"sprc\":\"" + pc2
                + "\",\"krx_bdy_clpr\":\"" + pc3 + "\",\"opn_prc\":\"" + open + "\",\"acml_vlm\":\"" + volume + "\"}}";
        return String.format("00000000-0000-4000-8000-%012d\t%s\t%s\t%d\t%s", second, symbol, DAY0.plusSeconds(second), price, raw);
    }

    private record Counts(int mid, int high) {
    }

    private static Counts moves(List<String> lines, Path dir) throws IOException {
        Path input = dir.resolve("snapshots.tsv");
        Files.writeString(input, lines.stream().collect(Collectors.joining("\n", "", "\n")));
        int[] total = new int[2];
        new ApplicationContextRunner()
                .withInitializer(new ConfigDataApplicationContextInitializer())
                .withUserConfiguration(Wiring.class)
                .run(context -> {
                    MoveReplayTest.Result result = MoveReplayTest.replay(context.getBean(MarketProperties.class), input, Set.of());
                    total[0] = result.published().get(MoveLevel.MID);
                    total[1] = result.published().get(MoveLevel.HIGH);
                });
        return new Counts(total[0], total[1]);
    }

    private static final long PC = 10_000;

    // 전일 종가는 감지에 쓰지 않는다. 값은 모두 PC로 둔다.
    private static List<String> flat(int from, int to, long price) {
        return rows("TEST01", seg(from, to, price, PC, PC, 1_000));
    }

    // 거의 평탄한 값 중 한 행만 +7.55% 튀고 곧 제자리로 돌아온다. 튄 행이 들어올 때도, 10분 뒤 튄 행이 비교 기준이 될 때도 내지 않는다.
    @Test
    void aSingleSpikedRowIsNotPublishedNeitherWhenItEntersNorTenMinutesLater(@TempDir Path dir) throws IOException {
        List<String> lines = flat(0, 112, 10_000);
        lines.add(line("TEST01", 113 + OFFSET, 10_755, PC, PC, PC, PC, 1_000));
        lines.addAll(flat(114, 1_000, 10_000));

        assertThat(moves(lines, dir)).isEqualTo(new Counts(0, 0));
    }

    // 장 시작 직후 첫 체결 전(시가·누적 거래량 0) 응답은 비교 기준이 아니다. 기준이었다면 +3%라 중이 나갔을 것이다.
    @Test
    void rowsBeforeTheFirstTradeAreNotTheBaseline(@TempDir Path dir) throws IOException {
        List<String> lines = rows("TEST01", seg(0, 22, 10_000, PC, 0, 0), seg(23, 700, 10_300, PC, 10_300, 1_000));

        assertThat(moves(lines, dir)).isEqualTo(new Counts(0, 0));
    }

    // 09:10 전 시세(장 시작 직후)는 기준이 아니다. 09:00~09:09 값이 10000이고 09:10부터 10500으로 이어져도 변동이 아니다.
    @Test
    void pricesBeforeTheBaselineStartTimeAreNeverTheBaseline(@TempDir Path dir) throws IOException {
        List<String> lines = new ArrayList<>();
        for (int s = 0; s < 600; s++) {
            lines.add(line("TEST01", s, 10_000, PC, PC, PC, PC, 1_000));
        }
        for (int s = 600; s <= 1_500; s++) {
            lines.add(line("TEST01", s, 10_500, PC, PC, PC, PC, 1_000));
        }

        assertThat(moves(lines, dir)).isEqualTo(new Counts(0, 0));
    }

    // 09:10 이후 시세끼리의 변동은 잡는다(09:10~09:20 사이는 09:10 이후 가장 이른 시세와 비교한다).
    @Test
    void aMoveBetweenPricesAfterTheBaselineStartTimeIsPublishedEvenWithinTheFirstTenMinutes(@TempDir Path dir) throws IOException {
        List<String> lines = new ArrayList<>();
        for (int s = 0; s < 660; s++) {
            lines.add(line("TEST01", s, 10_000, PC, PC, PC, PC, 1_000));
        }
        for (int s = 660; s <= 800; s++) {
            lines.add(line("TEST01", s, s < 700 ? 10_000 : 10_450, PC, PC, PC, PC, 1_000));
        }

        // 09:11(660초) 값 10000이 기준이고 09:11:40(700초)부터 +4.5%가 이어져 상 한 건이다. 상 직후 같은 움직임은 중으로 내리지 않는다.
        assertThat(moves(lines, dir)).isEqualTo(new Counts(0, 1));
    }

    @Test
    void aMidSizedMoveThatLastsIsPublishedOnceAsMid(@TempDir Path dir) throws IOException {
        List<String> lines = flat(0, 399, 10_000);
        lines.addAll(flat(400, 459, 10_350));

        assertThat(moves(lines, dir)).isEqualTo(new Counts(1, 0));
    }

    @Test
    void aHighSizedMoveThatLastsIsPublishedOnceAsHighAndNotAgainAsMid(@TempDir Path dir) throws IOException {
        List<String> lines = flat(0, 399, 10_000);
        lines.addAll(flat(400, 1_500, 10_500));

        // 상 뒤에도 같은 변동이 10분 동안 감지된다. 상은 2시간 간격에 막히지만 같은 움직임이라 중으로 내리지 않는다.
        assertThat(moves(lines, dir)).isEqualTo(new Counts(0, 1));
    }

    @Test
    void aMoveThatLastsOnlyTwoRowsIsNotPublished(@TempDir Path dir) throws IOException {
        List<String> lines = flat(0, 399, 10_000);
        lines.addAll(flat(400, 401, 10_350));
        lines.addAll(flat(402, 460, 10_000));

        assertThat(moves(lines, dir)).isEqualTo(new Counts(0, 0));
    }

    @Test
    void aMidFollowedByAHighWithinTheMidIntervalPublishesBoth(@TempDir Path dir) throws IOException {
        // +2.5%(중) 뒤 20분 안에 다시 +4.4%(상). 중의 간격이 상을 막지 않는다. 상 뒤 같은 움직임은 상이 막혀도 중으로 내리지 않는다.
        List<String> lines = flat(0, 399, 10_000);
        lines.addAll(flat(400, 1_199, 10_250));
        lines.addAll(flat(1_200, 1_400, 10_700));

        assertThat(moves(lines, dir)).isEqualTo(new Counts(1, 1));
    }

    @Test
    void aMidHeldBackByTheIntervalIsPublishedOnlyWhenItGoesThreePercentFurther(@TempDir Path dir) throws IOException {
        // 중(+2.5%) 뒤 30분쯤 지나 10분 새 +2.15%가 또 와도 마지막 중 가격 대비 3% 미만이라 간격(120분) 안에서 막힌다.
        List<String> held = flat(0, 399, 10_000);
        held.addAll(flat(400, 2_199, 10_250));
        held.addAll(flat(2_200, 2_900, 10_470));
        assertThat(moves(held, dir)).isEqualTo(new Counts(1, 0));

        // 같은 자리에서 +3.3%(10590)이면 간격 안이라도 나간다. 10분 새 2.1% 이상 4% 미만이어야 중으로 보인다.
        List<String> further = flat(0, 399, 10_000);
        further.addAll(flat(400, 2_199, 10_250));
        further.addAll(flat(2_200, 2_900, 10_490));
        further.addAll(flat(2_901, 3_600, 10_700));
        assertThat(moves(further, dir).mid()).isGreaterThanOrEqualTo(2);
    }

    @Test
    void aSecondHighWithinTwoHoursGoesOutAsMidNotAsHigh(@TempDir Path dir) throws IOException {
        // 상(+5%) 직후 같은 움직임은 나가지 않고, 약 30분 뒤 새 +5%(그 사이 10분 비교값이 기준 아래로 내려감)만 중으로 나간다(상은 2시간 간격에 막힘).
        List<String> lines = flat(0, 399, 10_000);
        lines.addAll(flat(400, 2_199, 10_500));
        lines.addAll(flat(2_200, 3_000, 11_050));

        assertThat(moves(lines, dir)).isEqualTo(new Counts(1, 1));
    }
}
