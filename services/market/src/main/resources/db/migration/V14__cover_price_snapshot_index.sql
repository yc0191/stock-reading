-- 장중 흐름 조회(IntradaySeriesRepository)가 종목 하나의 하루 시세를 읽을 때 표를 읽지 않고 색인만 읽게
-- 가격과 받은 시각을 색인에 함께 담는다. 시세 한 줄에 응답 원문이 들어 있어 한 블록에 몇 줄만 들어가고 종목이 섞여 쌓이므로,
-- 색인으로 위치만 찾고 값은 표에서 읽으면 줄마다 블록을 하나씩 읽어 마감 후 판 조회가 수십 초 걸렸다(#105).
-- 종목·시세 시각만 쓰는 다른 조회도 이 색인을 그대로 쓰므로 옛 색인은 지운다.
-- 파티션 표의 색인은 CONCURRENTLY로 만들 수 없어 만드는 동안 시세 쓰기가 잠깐 막힌다. 운영은 장 전 배포 때 적용된다.
CREATE INDEX idx_price_snapshot_symbol_as_of_cover ON price_snapshot (symbol, as_of DESC) INCLUDE (price, received_at);
DROP INDEX idx_price_snapshot_symbol_as_of;
