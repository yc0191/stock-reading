package dev.stockreading.market.snapshot;

import java.math.BigDecimal;
import java.time.OffsetDateTime;
import java.time.ZoneId;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import dev.stockreading.market.MarketProperties;

/**
 * 감지 결과를 market.move 발행으로 잇는다. 감지(MoveDetector)는 10분 전 가격 대비 변동률 하나로 중·상을 가르고,
 * 발행하려면 관문을 지난다.
 * 첫째, 변동 조건(중 기준 이상)이 받은 스냅샷 기준으로 confirmCount건 연속 이어지고, 그 가격들이 허용 폭 안에 모여야 한다
 * (한 건만 튄 값은 조건이 이어지던 중이어도 발행하지 않는다).
 * 둘째, 상은 같은 종목을 highRepublishIntervalMinutes에 한 번만 낸다. 중 간격과 따로 세므로 중 때문에 상이 막히지 않는다.
 * 셋째, 중은 종목·레벨별로 한 번 발행한 뒤 마지막 발행 가격에서 임계값 이상 더 움직일 때만 재발행하고, 같은 종목의 마지막 중 발행 뒤
 * 재발행 간격 안이면 마지막 발행 가격 대비 예외 비율 이상 더 움직일 때만 발행한다. 간격 때문에 막은 변동은 그 시점의 가격으로
 * 상태에 남겨, 간격이 끝나도 새 움직임 없이 발행하지 않는다. 감지 조건이 풀려도 그날은 마지막 발행 가격을 남긴다.
 * 풀린 뒤 다시 발행하는 변동은 새 변동으로 보고 시작 시각을 새로 잡는다. 판단 불가(UNKNOWN) 스냅샷이 끼면 연속 건수를 다시 센다.
 * 넷째, 상이 막힌 상 크기의 변동은 중 관문이 허락하면 중으로 낸다. 단 방금 상을 낸 같은 움직임(10분 비교값이 중 기준 아래로
 * 내려간 적 없음)이면 크기가 중으로 줄어도 중으로 내지 않는다. 비교값이 기준 아래로 내려갔다 다시 올라온 새 움직임만 중 관문으로 간다.
 * 상과 중은 따로 세므로 상을 낸 뒤에도 중 크기의 변동은 중 관문만 본다.
 * 연속 확인과 레벨별 상태는 그날(한국 날짜) 것만 쓴다. 장이 끝나면 조건이 풀렸다는 판정이 오지 않아 상태가 다음 거래일까지 남는데,
 * 그대로 쓰면 다음 날 첫 변동의 시각과 근거 범위가 지난 거래일이 된다.
 */
@Component
class MoveTracker {

    private static final Logger log = LoggerFactory.getLogger(MoveTracker.class);
    private static final ZoneId ZONE = ZoneId.of("Asia/Seoul");

    private final MoveDetector detector;
    private final MoveStateRepository states;
    private final MovePublisher publisher;
    private final MarketProperties properties;
    // 연속 확인용 메모리 상태. 종목 수만큼만 커지고, 재시작하면 비어서 연속 건수를 처음부터 센다.
    private final Map<String, Streak> streaks = new ConcurrentHashMap<>();
    // 상을 낸 종목의 그 시각. 10분 비교값이 중 기준 아래로 내려가기(CLEAR) 전까지는 같은 움직임으로 보고, 막힌 상을 중으로 내리지 않는다.
    // 재시작하면 비므로 DB 상태에는 영향이 없다.
    private final Map<String, OffsetDateTime> highMoves = new ConcurrentHashMap<>();

    MoveTracker(MoveDetector detector, MoveStateRepository states, MovePublisher publisher, MarketProperties properties) {
        this.detector = detector;
        this.states = states;
        this.publisher = publisher;
        this.properties = properties;
    }

    /** 같은 방향의 변동 조건이 이어진 건수. 방향이 바뀌면 새로 센다. */
    private static final class Streak {
        final int direction;
        final OffsetDateTime firstAsOf;
        // 마지막 confirmCount건의 가격. 조건만 세면 이어지던 변동에 튄 값 한 건이 끼어도 확인을 이어받으므로 가격이 모였는지도 본다.
        final Deque<Long> recentPrices = new ArrayDeque<>();
        int count = 1;
        boolean suppressionLogged;
        boolean highSuppressionLogged;
        boolean midPublishedLogged;

        Streak(int direction, OffsetDateTime firstAsOf, long price) {
            this.direction = direction;
            this.firstAsOf = firstAsOf;
            recentPrices.addLast(price);
        }
    }

    void onSnapshot(String symbol, OffsetDateTime asOf, long price, String raw, String correlationId) {
        Evaluation evaluation = detector.evaluate(symbol, asOf, price, raw);
        switch (evaluation.outcome()) {
            case CLEAR -> {
                streaks.remove(symbol);
                highMoves.remove(symbol);
                states.markEnded(symbol, MoveLevel.MID, asOf);
            }
            // 판단할 수 없는 스냅샷이 끼면 연속이 아니므로 건수를 처음부터 다시 센다. 저장한 발행 상태는 그대로 둔다.
            case UNKNOWN -> streaks.remove(symbol);
            case DETECTED -> {
                Streak streak = countStreak(symbol, asOf, price, evaluation.detection());
                if (streak.count >= properties.confirmCount() && pricesAgree(streak)) {
                    publishIfAllowed(symbol, asOf, price, evaluation.detection(), streak, correlationId);
                }
            }
        }
    }

    private Streak countStreak(String key, OffsetDateTime asOf, long price, Detection detection) {
        int direction = detection.changePercent().signum();
        return streaks.compute(key, (k, streak) -> {
            if (streak == null || streak.direction != direction || fromEarlierDay(streak.firstAsOf, asOf)) {
                return new Streak(direction, asOf, price);
            }
            streak.count++;
            streak.recentPrices.addLast(price);
            while (streak.recentPrices.size() > Math.max(1, properties.confirmCount())) {
                streak.recentPrices.removeFirst();
            }
            return streak;
        });
    }

    /** 확인한 가격들이 가장 낮은 가격 대비 허용 폭 안에 모여 있는지. */
    private boolean pricesAgree(Streak streak) {
        long low = streak.recentPrices.stream().mapToLong(Long::longValue).min().orElse(0);
        long high = streak.recentPrices.stream().mapToLong(Long::longValue).max().orElse(0);
        if (low <= 0) {
            return true;
        }
        return ChangeRate.percent(low, high).compareTo(properties.confirmSpreadPercent()) <= 0;
    }

    private void publishIfAllowed(
            String symbol, OffsetDateTime asOf, long price, Detection detection, Streak streak, String correlationId) {
        // 새 변동의 시각은 감지 규칙의 시각과 연속 확인이 시작된 스냅샷의 시각 중 이른 쪽이다.
        OffsetDateTime detectedStart = detection.moveStartedAt().isBefore(streak.firstAsOf)
                ? detection.moveStartedAt() : streak.firstAsOf;
        BigDecimal midThreshold = properties.windowMidThresholdPercent();
        if (detection.level() == MoveLevel.HIGH && publishHigh(symbol, asOf, price, detection, detectedStart, streak, correlationId)) {
            highMoves.put(symbol, asOf);
            return;
        }
        // 상을 낸 뒤 비교값이 중 기준 아래로 한 번도 내려가지 않았으면 같은 움직임이다. 크기가 상이든 중으로 줄었든 중으로 또 내지 않는다.
        OffsetDateTime highAt = highMoves.get(symbol);
        if (highAt != null && !fromEarlierDay(highAt, asOf)) {
            return;
        }
        publishMid(symbol, asOf, price, detection.atLevel(MoveLevel.MID, midThreshold), detectedStart, streak, correlationId);
    }

    /** 상 간격이 지났으면 상으로 발행하고 true, 간격 안이라 막았으면 false(중 관문으로 내려간다). */
    private boolean publishHigh(
            String symbol, OffsetDateTime asOf, long price, Detection detection, OffsetDateTime startedAt, Streak streak,
            String correlationId) {
        Optional<MoveState> last = states.find(symbol, MoveLevel.HIGH);
        if (last.isPresent() && asOf.isBefore(last.get().lastPublishedAt().plusMinutes(properties.highRepublishIntervalMinutes()))) {
            // 상 크기 변동이 이어지는 동안 스냅샷마다 남기지 않도록 연속 확인이 이어지는 동안 한 번만 남긴다.
            if (!streak.highSuppressionLogged) {
                streak.highSuppressionLogged = true;
                log.info("{} high move not published: last high was published at {} within {} minutes",
                        symbol, last.get().lastPublishedAt(), properties.highRepublishIntervalMinutes());
            }
            return false;
        }
        // 발행한 뒤에 상태를 저장하므로 저장이 실패하면 중복은 있어도 누락은 없다. 상은 발행마다 새 변동이다.
        publisher.publish(symbol, detection, startedAt, asOf, correlationId);
        states.save(symbol, MoveLevel.HIGH, price, startedAt, asOf);
        // 다음 변동의 연속 확인과 시작 시각이 이번 상에서 이어받지 않고 새로 잡히게 한다.
        streaks.remove(symbol);
        return true;
    }

    private void publishMid(
            String symbol, OffsetDateTime asOf, long price, Detection detection, OffsetDateTime detectedStart, Streak streak,
            String correlationId) {
        Optional<MoveState> state = states.find(symbol, MoveLevel.MID);
        // 끝난 변동은 시작 시각 칸에 풀린 시각이 들어 있으므로 지난 거래일 여부는 마지막 발행 시각으로 본다.
        if (state.isPresent() && fromEarlierDay(state.get().lastPublishedAt(), asOf)) {
            states.delete(symbol, MoveLevel.MID);
            state = Optional.empty();
        }
        if (state.isPresent() && !movedFurther(state.get().lastPublishedPrice(), price, detection.thresholdPercent())) {
            // 변동이 이어지는 동안 스냅샷마다 남기지 않도록 연속 확인이 이어지는 동안 한 번만 남긴다.
            if (!streak.midPublishedLogged) {
                streak.midPublishedLogged = true;
                log.info("{} mid move already published at {}, change since then is below {}%",
                        symbol, state.get().lastPublishedPrice(), detection.thresholdPercent());
            }
            return;
        }
        // 이미 시작된 변동이면 처음 시각을 유지한다.
        Optional<MoveState> ongoing = state.filter(s -> !s.ended());
        OffsetDateTime startedAt = ongoing.map(MoveState::moveStartedAt).orElse(detectedStart);
        if (insideRepublishInterval(symbol, asOf, price, detection, streak)) {
            // 막은 변동도 이 레벨의 상태로 남겨, 간격이 끝나는 순간 새 움직임 없이 발행되지 않게 한다.
            if (ongoing.isEmpty()) {
                states.save(symbol, MoveLevel.MID, price, startedAt, asOf);
            }
            return;
        }
        publisher.publish(symbol, detection, startedAt, asOf, correlationId);
        states.save(symbol, MoveLevel.MID, price, startedAt, asOf);
        states.saveLastPublish(symbol, price, asOf);
    }

    /** 간격 안이라 발행하지 않은 변동은 연속 확인이 이어지는 동안 한 번만 로그에 남긴다. */
    private boolean insideRepublishInterval(
            String symbol, OffsetDateTime asOf, long price, Detection detection, Streak streak) {
        int minutes = properties.republishIntervalMinutes();
        if (minutes <= 0) {
            return false;
        }
        Optional<LastPublish> last = states.findLastPublish(symbol);
        if (last.isEmpty() || !asOf.isBefore(last.get().publishedAt().plusMinutes(minutes))) {
            return false;
        }
        if (movedFurther(last.get().price(), price, properties.republishExceptionPercent())) {
            return false;
        }
        if (!streak.suppressionLogged) {
            streak.suppressionLogged = true;
            log.info("{} {} move not published: last mid move was published at {} within {} minutes, change since then is below {}%",
                    symbol, detection.level().wire(), last.get().publishedAt(), minutes, properties.republishExceptionPercent());
        }
        return true;
    }

    /** 지난 시세를 나중에 재생할 때 오늘 상태를 지우지 않도록, 이른 날짜만 지난 거래일 상태로 본다. */
    static boolean fromEarlierDay(OffsetDateTime stored, OffsetDateTime asOf) {
        return stored.atZoneSameInstant(ZONE).toLocalDate().isBefore(asOf.atZoneSameInstant(ZONE).toLocalDate());
    }

    private static boolean movedFurther(long lastPublishedPrice, long price, BigDecimal threshold) {
        if (lastPublishedPrice <= 0) {
            return true;
        }
        return ChangeRate.percent(lastPublishedPrice, price).abs().compareTo(threshold) >= 0;
    }
}
