package com.dan.sagaflow.payment.domain;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.junit.jupiter.api.Test;

class PaymentStatusTest {

    @Test
    void 허용되는_전이는_COMPLETED에서_REFUNDED뿐이다() {
        for (PaymentStatus from : PaymentStatus.values()) {
            for (PaymentStatus to : PaymentStatus.values()) {
                boolean expected = from == PaymentStatus.COMPLETED && to == PaymentStatus.REFUNDED;
                assertThat(from.canTransitionTo(to)).as("%s -> %s", from, to).isEqualTo(expected);
            }
        }
    }

    @Test
    void 성공한_결제는_한_번만_환불할_수_있다() {
        Payment payment = Payment.completed(1L, 10_000L);

        payment.refund();

        assertThat(payment.getStatus()).isEqualTo(PaymentStatus.REFUNDED);
        assertThatThrownBy(payment::refund).isInstanceOf(IllegalStateException.class);
    }

    @Test
    void 실패한_결제는_환불할_수_없다() {
        Payment payment = Payment.failed(1L, 10_000L, "한도 초과");

        assertThatThrownBy(payment::refund).isInstanceOf(IllegalStateException.class);
        assertThat(payment.getStatus()).isEqualTo(PaymentStatus.FAILED);
    }
}
