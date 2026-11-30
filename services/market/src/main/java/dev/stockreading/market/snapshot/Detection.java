package dev.stockreading.market.snapshot;

import java.math.BigDecimal;
import java.time.OffsetDateTime;

/**
 * 감지된 변동 하나. moveStartedAt은 감지 규칙이 정한 변동 시각이다.
 * todayChangePercent는 감지한 스냅샷 원문의 전일 종가 대비 변동률이며, 전일 종가를 정하지 못하면 null이다(표시용, 감지와 무관).
 */
record Detection(
        MoveLevel level,
        long previousPrice,
        long price,
        BigDecimal changePercent,
        BigDecimal thresholdPercent,
        OffsetDateTime moveStartedAt,
        BigDecimal todayChangePercent) {

    Detection(MoveLevel level, long previousPrice, long price, BigDecimal changePercent,
            BigDecimal thresholdPercent, OffsetDateTime moveStartedAt) {
        this(level, previousPrice, price, changePercent, thresholdPercent, moveStartedAt, null);
    }

    /** 같은 변동을 다른 레벨의 기준 비율로 다시 본다. 상이 막혔을 때 같은 변동을 중으로 내는 데 쓴다. */
    Detection atLevel(MoveLevel other, BigDecimal otherThresholdPercent) {
        return new Detection(other, previousPrice, price, changePercent, otherThresholdPercent, moveStartedAt, todayChangePercent);
    }
}
