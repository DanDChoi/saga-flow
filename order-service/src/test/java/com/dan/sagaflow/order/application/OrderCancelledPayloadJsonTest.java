package com.dan.sagaflow.order.application;

import static org.assertj.core.api.Assertions.assertThat;

import com.dan.sagaflow.common.event.EventEnvelope;
import com.dan.sagaflow.common.event.OrderCancelledPayload;
import org.junit.jupiter.api.Test;
import tools.jackson.core.type.TypeReference;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/**
 * ORDER_CANCELLED가 outbox에 저장되는 JSON 형태 그대로 소비자 쪽에서 다시 읽히는지 확인한다.
 * 소비자는 봉투를 JsonNode로 읽고 eventType을 본 뒤 payload만 해당 타입으로 바꾼다. (기존 consumer들과 같은 방식)
 */
class OrderCancelledPayloadJsonTest {

    private final JsonMapper jsonMapper = JsonMapper.builder().build();

    @Test
    void 봉투에_담아_직렬화한_뒤_소비자_방식으로_다시_읽을_수_있다() {
        OrderCancelledPayload payload =
                new OrderCancelledPayload(42L, 100L, 3, OrderCancelledPayload.REASON_TIMEOUT);
        String json = jsonMapper.writeValueAsString(
                EventEnvelope.of(OrderCancelledPayload.EVENT_TYPE, "42", payload));

        EventEnvelope<JsonNode> read = jsonMapper.readValue(json, new TypeReference<EventEnvelope<JsonNode>>() {});

        assertThat(read.eventType()).isEqualTo("ORDER_CANCELLED");
        assertThat(read.aggregateId()).isEqualTo("42");
        assertThat(jsonMapper.treeToValue(read.payload(), OrderCancelledPayload.class)).isEqualTo(payload);
    }
}
