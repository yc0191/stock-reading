package dev.stockreading.market.snapshot;

/** 급변동 레벨. wire 값은 market.move 계약의 level이고, 상태 저장소의 구분 값으로도 쓴다. */
enum MoveLevel {
    MID("mid"),
    HIGH("high");

    private final String wire;

    MoveLevel(String wire) {
        this.wire = wire;
    }

    String wire() {
        return wire;
    }
}
