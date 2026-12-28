package com.dan.sagaflow.inventory.application;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;

import com.dan.sagaflow.common.event.OrderCancelledPayload;
import com.dan.sagaflow.common.event.OrderCreatedPayload;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

class OrderEventConsumerTest {

    static final String MESSAGE = """
            {"eventId":"e-1","eventType":"ORDER_CREATED","aggregateId":"7",
             "occurredAt":"2026-11-22T00:00:00Z",
             "payload":{"orderId":7,"customerId":1,"productId":100,"quantity":3,"totalAmount":15000}}
            """;

    StockService stockService = mock(StockService.class);
    OrderEventConsumer consumer = new OrderEventConsumer(JsonMapper.builder().build(), stockService);

    @Test
    void ORDER_CREATED_메시지를_받으면_주문_내용으로_재고를_확보한다() {
        consumer.onOrderEvent(MESSAGE);

        verify(stockService).reserve(eq("e-1"), eq(new OrderCreatedPayload(7L, 1L, 100L, 3, 15_000L)));
    }

    @Test
    void ORDER_CANCELLED_메시지는_재고를_확보하지_않고_취소_처리로_넘긴다() {
        consumer.onOrderEvent("""
                {"eventId":"e-2","eventType":"ORDER_CANCELLED","aggregateId":"7",
                 "occurredAt":"2026-12-28T00:00:00Z",
                 "payload":{"orderId":7,"productId":100,"quantity":3,"reason":"TIMEOUT"}}
                """);

        verify(stockService).cancelReservation("e-2", new OrderCancelledPayload(7L, 100L, 3, "TIMEOUT"));
        verify(stockService, never()).reserve(any(), any());
    }

    @Test
    void 모르는_타입의_메시지는_무시한다() {
        consumer.onOrderEvent("""
                {"eventId":"e-3","eventType":"ORDER_SOMETHING","aggregateId":"7",
                 "occurredAt":"2026-12-28T00:00:00Z","payload":{}}
                """);

        verifyNoInteractions(stockService);
    }
}
