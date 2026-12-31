package com.dan.sagaflow.payment.application;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;

import com.dan.sagaflow.common.event.OrderCancelledPayload;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

class OrderEventConsumerTest {

    PaymentService paymentService = mock(PaymentService.class);
    OrderEventConsumer consumer = new OrderEventConsumer(JsonMapper.builder().build(), paymentService);

    @Test
    void ORDER_CANCELLED_메시지는_취소_처리로_넘긴다() {
        consumer.onOrderEvent("""
                {"eventId":"e-1","eventType":"ORDER_CANCELLED","aggregateId":"7",
                 "occurredAt":"2026-12-31T00:00:00Z",
                 "payload":{"orderId":7,"productId":100,"quantity":3,"reason":"TIMEOUT"}}
                """);

        verify(paymentService).cancel("e-1", new OrderCancelledPayload(7L, 100L, 3, "TIMEOUT"));
    }

    @Test
    void ORDER_CREATED_메시지는_무시한다() {
        consumer.onOrderEvent("""
                {"eventId":"e-2","eventType":"ORDER_CREATED","aggregateId":"7",
                 "occurredAt":"2026-12-31T00:00:00Z",
                 "payload":{"orderId":7,"customerId":1,"productId":100,"quantity":3,"totalAmount":15000}}
                """);

        verifyNoInteractions(paymentService);
    }
}
