package dev.stockreading.market;

import java.math.BigDecimal;
import java.time.LocalTime;
import java.util.List;

import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * @param windowMinutes 급변동이 현재 시세와 비교할 이전 시세의 시점(분 전). 창 안에서 가장 오래된 사용할 수 있는 스냅샷을 기준으로 쓴다.
 * @param baselineStartTime 비교 기준으로 쓰는 시세의 그날(한국 시각) 시작 시각. 이 시각 전 시세(장 시작 직후 시가 튐)는 기준으로 쓰지 않고,
 *        이 시각 전에는 급변동을 판단하지 않는다. 10분 전이 이 시각보다 이르면 이 시각 이후 가장 이른 시세를 기준으로 쓴다.
 * @param windowMidThresholdPercent 창의 기준 대비 이 값(%) 이상 변하면(절댓값) 중 이상의 급변동으로 본다.
 * @param windowHighThresholdPercent 창의 기준 대비 이 값(%) 이상 변하면(절댓값) 상이다. 이보다 작고 중 기준 이상이면 중이다.
 * @param prevCloseFields 응답 원문(raw)에서 읽을 전일 종가 후보 필드들. 급변동 감지에는 쓰지 않고 표시용 오늘 등락률
 *        (market.move의 todayChangePercent)과 데일리 판 하루 등락 대체값에만 쓴다. 점(.)으로 중첩 경로를 쓰고,
 *        절반을 넘는 필드가 같은 값일 때만 그 값을 전일 종가로 쓴다. 비우면 두 값을 싣지 않는다.
 * @param openPriceFields 개장 흐름이 응답 원문(raw)에서 읽을 시가 칸. 점(.)으로 중첩 경로를 쓰고, 앞에서부터 처음 읽히는 값을 쓴다.
 *        읽히는 값이 없으면 개장 흐름은 09:00 이후 첫 스냅샷 가격을 시가로 쓰고 그 사실을 표시한다.
 * @param confirmCount 변동 조건이 받은 스냅샷 기준으로 이 건수만큼 연속 이어질 때만 발행한다. 1이면 바로 발행한다.
 * @param confirmSpreadPercent 연속 확인한 마지막 confirmCount건의 가격이 가장 낮은 가격 대비 이 값(%) 안에 모여 있을 때만 발행한다.
 * @param firstTradeFields 첫 체결 전 응답을 알아보는 원문 필드들. 점(.)으로 중첩 경로를 쓰고, 모든 필드 값이 0이면
 *        그 스냅샷을 비교 기준에서 뺀다. 비우면 거르지 않는다.
 * @param republishIntervalMinutes 중을 발행한 같은 종목을 다시 중으로 발행하지 않는 시간(분). 0이면 끈다.
 * @param republishExceptionPercent 중 재발행 간격 안이라도 마지막 중 발행 가격 대비 이 값(%) 이상 더 움직이면 발행한다.
 * @param highRepublishIntervalMinutes 상을 발행한 같은 종목을 다시 상으로 발행하지 않는 시간(분). 예외 비율은 없다.
 *        상과 중의 간격은 따로 센다. 0 이하로 두지 않는다(이어지는 변동이 스냅샷마다 상으로 나간다).
 */
@ConfigurationProperties("market")
public record MarketProperties(
        int windowMinutes,
        LocalTime baselineStartTime,
        BigDecimal windowMidThresholdPercent,
        BigDecimal windowHighThresholdPercent,
        List<String> prevCloseFields,
        List<String> openPriceFields,
        int confirmCount,
        BigDecimal confirmSpreadPercent,
        List<String> firstTradeFields,
        int republishIntervalMinutes,
        BigDecimal republishExceptionPercent,
        int highRepublishIntervalMinutes) {
}
