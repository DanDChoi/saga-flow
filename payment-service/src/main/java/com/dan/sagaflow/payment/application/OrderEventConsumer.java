package com.dan.sagaflow.payment.application;

import com.dan.sagaflow.common.event.EventEnvelope;
import com.dan.sagaflow.common.event.OrderCancelledPayload;
import com.dan.sagaflow.common.event.Topics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import tools.jackson.core.type.TypeReference;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/**
 * order-events 토픽을 구독한다. ORDER_CANCELLED만 골라 취소 처리로 넘긴다. (Day 63)
 * 결제는 ORDER_CREATED가 아니라 재고가 확보된 뒤의 STOCK_RESERVED로 시작하므로 생성 이벤트는 무시한다.
 */
@Component
public class OrderEventConsumer {

    private static final Logger log = LoggerFactory.getLogger(OrderEventConsumer.class);

    private final JsonMapper jsonMapper;
    private final PaymentService paymentService;

    public OrderEventConsumer(JsonMapper jsonMapper, PaymentService paymentService) {
        this.jsonMapper = jsonMapper;
        this.paymentService = paymentService;
    }

    @KafkaListener(topics = Topics.ORDER_EVENTS)
    public void onOrderEvent(String message) {
        EventEnvelope<JsonNode> event =
                jsonMapper.readValue(message, new TypeReference<EventEnvelope<JsonNode>>() {});

        if (!OrderCancelledPayload.EVENT_TYPE.equals(event.eventType())) {
            log.debug("결제 취소와 무관한 이벤트 무시 type={}", event.eventType());
            return;
        }

        OrderCancelledPayload payload = jsonMapper.treeToValue(event.payload(), OrderCancelledPayload.class);
        paymentService.cancel(event.eventId(), payload);
    }
}
