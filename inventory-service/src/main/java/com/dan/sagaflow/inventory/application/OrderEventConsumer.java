package com.dan.sagaflow.inventory.application;

import com.dan.sagaflow.common.event.EventEnvelope;
import com.dan.sagaflow.common.event.OrderCancelledPayload;
import com.dan.sagaflow.common.event.OrderCreatedPayload;
import com.dan.sagaflow.common.event.Topics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import tools.jackson.core.type.TypeReference;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/**
 * order-events 토픽을 구독한다. eventType을 보고 생성이면 재고를 확보하고, 취소면 취소 처리로 넘긴다.
 * 결과 이벤트는 StockService가 outbox에 기록한다.
 *
 * <p>타입별로 리스너를 따로 두지 않는다. 같은 consumer group의 리스너가 같은 토픽을 구독하면
 * 파티션을 나눠 갖기 때문에, 각 리스너가 자기 타입의 메시지를 모두 받지 못한다. (Day 60)
 */
@Component
public class OrderEventConsumer {

    private static final Logger log = LoggerFactory.getLogger(OrderEventConsumer.class);

    private final JsonMapper jsonMapper;
    private final StockService stockService;

    public OrderEventConsumer(JsonMapper jsonMapper, StockService stockService) {
        this.jsonMapper = jsonMapper;
        this.stockService = stockService;
    }

    @KafkaListener(topics = Topics.ORDER_EVENTS)
    public void onOrderEvent(String message) {
        EventEnvelope<JsonNode> event =
                jsonMapper.readValue(message, new TypeReference<EventEnvelope<JsonNode>>() {});
        log.info("주문 이벤트 수신 eventId={} type={} payload={}", event.eventId(), event.eventType(), event.payload());

        switch (event.eventType()) {
            case OrderCreatedPayload.EVENT_TYPE -> stockService.reserve(event.eventId(),
                    jsonMapper.treeToValue(event.payload(), OrderCreatedPayload.class));
            case OrderCancelledPayload.EVENT_TYPE -> stockService.cancelReservation(event.eventId(),
                    jsonMapper.treeToValue(event.payload(), OrderCancelledPayload.class));
            default -> log.debug("재고와 무관한 이벤트 무시 type={}", event.eventType());
        }
    }
}
