package com.dan.sagaflow.order.application;

import static org.assertj.core.api.Assertions.assertThat;

import com.dan.sagaflow.order.domain.Order;
import com.dan.sagaflow.order.domain.OrderRepository;
import com.dan.sagaflow.order.domain.OrderStatus;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.ActiveProfiles;

/**
 * order-service는 결과 이벤트를 받아 상태를 바꿀 뿐이라, 별도의 처리 기록(processed_event) 없이도
 * 중복 이벤트에 안전하다. 최종 상태(COMPLETED/CANCELLED)로 바꾸는 일은 두 번 해도 결과가 같고,
 * 이미 최종 상태인 주문에 대한 두 번째 전이는 Day 19의 상태 전이 규칙이 무시하기 때문이다.
 * (재고처럼 "-3"을 두 번 하면 "-6"이 되는 누적 연산과 다르다)
 */
@SpringBootTest
@ActiveProfiles("test")
class OrderEventIdempotencyTest {

    @Autowired
    PaymentEventConsumer paymentEventConsumer;

    @Autowired
    InventoryEventConsumer inventoryEventConsumer;

    @Autowired
    OrderRepository orderRepository;

    OrderStatus statusOf(Order order) {
        return orderRepository.findById(order.getId()).orElseThrow().getStatus();
    }

    String paymentCompleted(String eventId, long orderId) {
        return """
                {"eventId":"%s","eventType":"PAYMENT_COMPLETED","aggregateId":"%d",
                 "occurredAt":"2026-11-30T00:00:00Z","payload":{"orderId":%d,"paymentId":1,"amount":5000}}
                """.formatted(eventId, orderId, orderId);
    }

    String paymentFailed(String eventId, long orderId) {
        return """
                {"eventId":"%s","eventType":"PAYMENT_FAILED","aggregateId":"%d",
                 "occurredAt":"2026-11-30T00:00:00Z",
                 "payload":{"orderId":%d,"productId":100,"quantity":1,"reason":"결제 한도 초과"}}
                """.formatted(eventId, orderId, orderId);
    }

    String stockFailed(String eventId, long orderId) {
        return """
                {"eventId":"%s","eventType":"STOCK_FAILED","aggregateId":"%d",
                 "occurredAt":"2026-11-30T00:00:00Z","payload":{"orderId":%d,"productId":100,"reason":"재고 부족"}}
                """.formatted(eventId, orderId, orderId);
    }

    @Test
    void 결제_완료_이벤트가_두_번_와도_주문은_COMPLETED로_남는다() {
        Order order = orderRepository.save(Order.create(1L, 100L, 1, 5_000L));

        paymentEventConsumer.onPaymentEvent(paymentCompleted("o-dup-1", order.getId()));
        paymentEventConsumer.onPaymentEvent(paymentCompleted("o-dup-1", order.getId()));

        assertThat(statusOf(order)).isEqualTo(OrderStatus.COMPLETED);
    }

    @Test
    void 결제_실패_이벤트가_두_번_와도_주문은_CANCELLED로_남는다() {
        Order order = orderRepository.save(Order.create(1L, 100L, 1, 5_000L));

        paymentEventConsumer.onPaymentEvent(paymentFailed("o-dup-2", order.getId()));
        paymentEventConsumer.onPaymentEvent(paymentFailed("o-dup-2", order.getId()));

        assertThat(statusOf(order)).isEqualTo(OrderStatus.CANCELLED);
    }

    @Test
    void 재고_부족_이벤트가_두_번_와도_주문은_CANCELLED로_남는다() {
        Order order = orderRepository.save(Order.create(1L, 100L, 1, 5_000L));

        inventoryEventConsumer.onInventoryEvent(stockFailed("o-dup-3", order.getId()));
        inventoryEventConsumer.onInventoryEvent(stockFailed("o-dup-3", order.getId()));

        assertThat(statusOf(order)).isEqualTo(OrderStatus.CANCELLED);
    }

    @Test
    void 이미_완료된_주문에_취소_이벤트가_늦게_와도_상태는_바뀌지_않는다() {
        Order order = orderRepository.save(Order.create(1L, 100L, 1, 5_000L));
        paymentEventConsumer.onPaymentEvent(paymentCompleted("o-dup-4a", order.getId()));

        paymentEventConsumer.onPaymentEvent(paymentFailed("o-dup-4b", order.getId()));

        assertThat(statusOf(order)).isEqualTo(OrderStatus.COMPLETED);
    }
}
