package dev.stockreading.market.snapshot;

/**
 * 한 스냅샷의 평가 결과.
 * DETECTED는 10분 전 가격 대비 중 기준 이상, CLEAR는 그 미만이거나 비교할 이력이 없어 변동이 이어지지 않는 경우,
 * UNKNOWN은 기준 값을 쓸 수 없어 판단하지 못한 경우다(재발행 상태를 건드리지 않는다).
 */
record Evaluation(Outcome outcome, Detection detection) {

    enum Outcome {
        DETECTED, CLEAR, UNKNOWN
    }

    static Evaluation detected(Detection detection) {
        return new Evaluation(Outcome.DETECTED, detection);
    }

    static Evaluation clear() {
        return new Evaluation(Outcome.CLEAR, null);
    }

    static Evaluation unknown() {
        return new Evaluation(Outcome.UNKNOWN, null);
    }
}
