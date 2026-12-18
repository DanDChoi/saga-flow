package com.dan.sagaflow.common.event;

/**
 * ORDER_CANCELLED 이벤트의 payload. order-service가 주문을 스스로 취소했음을 알린다. (Day 52)
 *
 * <p>재고 부족/결제 실패로 인한 취소는 다른 서비스가 이미 알고 있어 이 이벤트를 내지 않는다.
 * 이 이벤트는 결과 이벤트가 오지 않아 order-service가 타임아웃으로 취소했을 때처럼 다른 서비스가 모르는 취소를 알리기 위한 것이다.
 * 받은 쪽은 자기가 이미 한 일을 되돌린다. inventory는 차감했던 재고를 복구하고, payment는 결제를 막거나 환불한다.
 *
 * <p>productId와 quantity는 로그와 확인용이다. 실제 복구 수량은 inventory가 자기 예약 기록을 기준으로 정한다. (Day 56~)
 * 이벤트에 실린 값을 믿고 되돌리면, 차감한 적 없는 재고를 늘리거나 두 번 늘릴 수 있기 때문이다.
 *
 * @param reason 취소 사유. 지금은 {@link #REASON_TIMEOUT}뿐이다.
 */
public record OrderCancelledPayload(
        Long orderId,
        Long productId,
        int quantity,
        String reason
) {

    /** EventEnvelope.eventType 값 */
    public static final String EVENT_TYPE = "ORDER_CANCELLED";

    /** 정해진 시간 안에 Saga가 끝나지 않아 취소했다. */
    public static final String REASON_TIMEOUT = "TIMEOUT";
}
