package dev.stockreading.market.snapshot;

import java.math.BigDecimal;
import java.time.OffsetDateTime;
import java.time.ZoneId;
import java.util.List;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import dev.stockreading.market.MarketProperties;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

/**
 * 스냅샷 하나를 "지금 가격 vs 10분 전 가격" 변동률 하나로 평가한다. 중 기준 이상이면 감지하고, 상 기준 이상이면 상 레벨이다.
 * 변동률은 코드가 계산한다(ADR-007). 전날 마감가는 감지에 쓰지 않고 표시용 오늘 등락률에만 쓴다.
 */
@Component
class MoveDetector {

    private static final Logger log = LoggerFactory.getLogger(MoveDetector.class);
    private static final ZoneId ZONE = ZoneId.of("Asia/Seoul");

    private final PriceSnapshotRepository repository;
    private final MarketProperties properties;
    private final ObjectMapper mapper;

    MoveDetector(PriceSnapshotRepository repository, MarketProperties properties, ObjectMapper mapper) {
        this.repository = repository;
        this.properties = properties;
        this.mapper = mapper;
    }

    /** 전일 종가 칸 목록을 비우면 오늘 등락률을 싣지 않는다. 감지에는 영향이 없다. */
    private boolean prevCloseEnabled() {
        List<String> fields = properties.prevCloseFields();
        return fields != null && !fields.isEmpty();
    }

    Evaluation evaluate(String symbol, OffsetDateTime asOf, long price, String raw) {
        BigDecimal today = null;
        if (prevCloseEnabled()) {
            Long prevClose = readPrevClose(symbol, raw);
            today = prevClose == null || prevClose <= 0 ? null : ChangeRate.percent(prevClose, price);
        }
        return evaluateWindow(symbol, asOf, price, today);
    }

    /**
     * 최근 N분 이력에서 첫 체결 전 응답과 연속 확인을 받지 못한 튄 점을 뺀 가장 오래된 스냅샷을 기준으로 삼는다.
     * 그날 baseline-start-time 전 시세는 기준으로 쓰지 않아, 창이 그 시각 전으로 걸치면 그 시각부터 본다.
     * 변동 시각은 기준 이후 스냅샷 중 기준 대비 변동률이 중 기준 미만이던 가장 최근 것의 시각이고,
     * 그런 스냅샷이 없으면 기준의 시각이다.
     */
    private Evaluation evaluateWindow(String symbol, OffsetDateTime asOf, long price, BigDecimal today) {
        BigDecimal midThreshold = properties.windowMidThresholdPercent();
        OffsetDateTime floor = baselineFloor(asOf);
        if (asOf.isBefore(floor)) {
            return Evaluation.clear();
        }
        OffsetDateTime naturalStart = asOf.minusMinutes(properties.windowMinutes());
        OffsetDateTime windowStart = naturalStart.isBefore(floor) ? floor : naturalStart;
        List<PricePoint> history = baseline(symbol, windowStart, floor, repository.findBetween(symbol, windowStart, asOf, firstTradeFields()));
        if (history.isEmpty()) {
            log.info("{} window skipped: no usable snapshot in the last {} minutes (first snapshot, collection gap or before the first trade)",
                    symbol, properties.windowMinutes());
            return Evaluation.clear();
        }
        PricePoint base = history.get(0);
        if (base.price() <= 0) {
            log.info("{} window skipped: baseline price is not positive", symbol);
            return Evaluation.unknown();
        }
        BigDecimal change = ChangeRate.percent(base.price(), price);
        if (change.abs().compareTo(midThreshold) < 0) {
            return Evaluation.clear();
        }
        OffsetDateTime startedAt = base.asOf();
        for (int i = history.size() - 1; i >= 1; i--) {
            PricePoint point = history.get(i);
            if (ChangeRate.percent(base.price(), point.price()).abs().compareTo(midThreshold) < 0) {
                startedAt = point.asOf();
                break;
            }
        }
        BigDecimal highThreshold = properties.windowHighThresholdPercent();
        boolean high = change.abs().compareTo(highThreshold) >= 0;
        return Evaluation.detected(new Detection(high ? MoveLevel.HIGH : MoveLevel.MID, base.price(), price, change,
                high ? highThreshold : midThreshold, startedAt, today));
    }

    /** 그날(한국 날짜) 비교 기준으로 쓸 수 있는 가장 이른 시각. */
    private OffsetDateTime baselineFloor(OffsetDateTime asOf) {
        return asOf.atZoneSameInstant(ZONE).toLocalDate().atTime(properties.baselineStartTime()).atZone(ZONE).toOffsetDateTime();
    }

    private List<String> firstTradeFields() {
        List<String> fields = properties.firstTradeFields();
        return fields == null ? List.of() : fields;
    }

    /**
     * 기준값으로 쓸 이력을 고른다. 첫 체결 전 응답은 현재가가 전일 종가 그대로라 빼고, 맨 앞의 튄 점도 뺀다.
     * 튄 점은 맨 앞 값과 임계값 미만으로 비슷한 연속 구간이 앞뒤를 합쳐 confirmCount건보다 짧고, 앞뒤 값이 모두 다른 경우다.
     * 같은 건수로 확인받지 못한 변동은 발행하지 않으므로 기준으로도 쓰지 않는다. 튄 점이 기준이 되면 한 창이 지난 뒤에
     * 제자리로 돌아온 값이 반대 방향 변동으로 발행된다. 앞 값이 없으면(수집이 처음 시작된 곳) 튄 점인지 알 수 없어 그대로 쓴다.
     */
    private List<PricePoint> baseline(String symbol, OffsetDateTime windowStart, OffsetDateTime floor, List<PricePoint> history) {
        List<PricePoint> traded = history.stream().filter(point -> !point.beforeFirstTrade()).toList();
        BigDecimal threshold = properties.windowMidThresholdPercent();
        List<PricePoint> prior = null;
        int start = 0;
        while (start < traded.size() && traded.get(start).price() > 0) {
            long basePrice = traded.get(start).price();
            int end = start + 1;
            while (end < traded.size() && similar(basePrice, traded.get(end).price(), threshold)) {
                end++;
            }
            int run = end - start;
            if (end == traded.size() || run >= properties.confirmCount()) {
                break;
            }
            if (start == 0) {
                // 창 앞에 이어지던 값이 있는지 본다. 꼭 필요할 때만 조회한다.
                if (prior == null) {
                    // 기준 시각 전 시세는 이어지던 값으로도 보지 않는다.
                    OffsetDateTime priorFrom = windowStart.minusMinutes(properties.windowMinutes());
                    if (priorFrom.isBefore(floor)) {
                        priorFrom = floor;
                    }
                    prior = !priorFrom.isBefore(windowStart) ? List.<PricePoint>of()
                            : repository.findLatestBetween(symbol, priorFrom, windowStart, properties.confirmCount() - 1,
                                    firstTradeFields()).stream().filter(point -> !point.beforeFirstTrade()).toList();
                }
                if (prior.isEmpty()) {
                    break;
                }
                for (int i = prior.size() - 1; i >= 0 && similar(basePrice, prior.get(i).price(), threshold); i--) {
                    run++;
                }
                if (run >= properties.confirmCount()) {
                    break;
                }
            }
            start = end;
        }
        return traded.subList(start, traded.size());
    }

    private static boolean similar(long basePrice, long price, BigDecimal threshold) {
        return ChangeRate.percent(basePrice, price).abs().compareTo(threshold) < 0;
    }

    /**
     * 제공자가 전일 종가 칸을 하루 안에서도 깨뜨려 보내서(2026-11-04 확인) 한 칸만 믿을 수 없다.
     * 읽을 수 있는 값 중 설정한 칸의 절반을 넘는 칸이 같은 값일 때만 그 값을 쓴다.
     */
    private Long readPrevClose(String symbol, String raw) {
        if (raw == null || raw.isBlank()) {
            log.info("{} prevClose skipped: snapshot has no raw response", symbol);
            return null;
        }
        JsonNode root;
        try {
            root = mapper.readTree(raw);
        } catch (JacksonException e) {
            log.info("{} prevClose skipped: raw response is not JSON", symbol);
            return null;
        }
        Long majority = RawQuote.majority(root, properties.prevCloseFields());
        if (majority == null) {
            log.info("{} prevClose skipped: no majority among {} fields", symbol, properties.prevCloseFields().size());
        }
        return majority;
    }
}
