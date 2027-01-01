package com.dan.sagaflow.payment.application;

import static org.assertj.core.api.Assertions.assertThat;

import com.dan.sagaflow.common.event.OrderCancelledPayload;
import com.dan.sagaflow.common.event.StockReservedPayload;
import com.dan.sagaflow.payment.domain.Payment;
import com.dan.sagaflow.payment.domain.PaymentRepository;
import com.dan.sagaflow.payment.domain.PaymentStatus;
import com.dan.sagaflow.payment.outbox.OutboxEventRepository;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.ActiveProfiles;

/** 주문 취소 처리. 테스트마다 다른 주문/이벤트 ID를 쓴다. */
@SpringBootTest
@ActiveProfiles("test")
class PaymentCancelTest {

    @Autowired
    PaymentService paymentService;

    @Autowired
    PaymentRepository paymentRepository;

    @Autowired
    OutboxEventRepository outboxEventRepository;

    static OrderCancelledPayload cancelled(long orderId) {
        return new OrderCancelledPayload(orderId, 100L, 3, OrderCancelledPayload.REASON_TIMEOUT);
    }

    List<Payment> paymentsOf(long orderId) {
        return paymentRepository.findAll().stream().filter(p -> p.getOrderId().equals(orderId)).toList();
    }

    @Test
    void 결제_기록이_없으면_CANCELLED_표시를_남기고_이벤트는_내지_않는다() {
        paymentService.cancel("cancel-701", cancelled(701L));

        assertThat(paymentsOf(701L)).extracting(Payment::getStatus).containsExactly(PaymentStatus.CANCELLED);
        assertThat(outboxEventRepository.findAll())
                .noneMatch(e -> e.getAggregateId().equals("701"));
    }

    @Test
    void 이미_결제한_주문이면_취소_표시를_추가하지_않는다() {
        paymentService.pay("pay-702", new StockReservedPayload(702L, 100L, 3, 15_000L));

        paymentService.cancel("cancel-702", cancelled(702L));

        assertThat(paymentsOf(702L)).extracting(Payment::getStatus).containsExactly(PaymentStatus.COMPLETED);
    }

    @Test
    void 다른_eventId로_취소가_또_와도_표시는_하나다() {
        paymentService.cancel("cancel-703-a", cancelled(703L));
        paymentService.cancel("cancel-703-b", cancelled(703L));

        assertThat(paymentsOf(703L)).hasSize(1);
    }
}
