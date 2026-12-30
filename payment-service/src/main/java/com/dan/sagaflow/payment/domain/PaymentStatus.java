package com.dan.sagaflow.payment.domain;

import java.util.Set;

/**
 * 결제 상태. (Day 62)
 *
 * <p>결제를 시도하면 COMPLETED 또는 FAILED로 시작한다.
 * CANCELLED는 결제를 시도하기 전에 주문이 취소되어, 앞으로도 결제하면 안 된다는 표시로 시작하는 상태다.
 * 이후에 바뀔 수 있는 것은 COMPLETED → REFUNDED(받은 돈을 돌려줌)뿐이다.
 * FAILED와 CANCELLED는 받은 돈이 없어 환불할 것이 없다.
 */
public enum PaymentStatus {
    COMPLETED,
    FAILED,
    CANCELLED,
    REFUNDED;

    /** 이 상태에서 바뀔 수 있는 다음 상태들. */
    public Set<PaymentStatus> allowedNext() {
        return switch (this) {
            case COMPLETED -> Set.of(REFUNDED);
            case FAILED, CANCELLED, REFUNDED -> Set.of();
        };
    }

    public boolean canTransitionTo(PaymentStatus next) {
        return allowedNext().contains(next);
    }
}
