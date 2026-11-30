-- 급변동 감지를 '10분 전 가격 대비 변동률' 하나로 바꾸면서 쓰지 않게 된 옛 감지 유형의 상태 행을 지운다.
-- 새 코드는 mid·high·lastPublish 행만 읽는다. lastPublish 행은 종목별 마지막 발행 기록이라 그대로 둔다.
DELETE FROM move_state WHERE detection_type IN ('window', 'prevClose', 'prevCloseHigh');
