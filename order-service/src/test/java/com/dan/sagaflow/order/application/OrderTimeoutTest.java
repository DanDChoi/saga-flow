package com.dan.sagaflow.order.application;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.dan.sagaflow.common.event.EventEnvelope;
import com.dan.sagaflow.common.event.OrderCancelledPayload;
import com.dan.sagaflow.common.event.Topics;
import com.dan.sagaflow.order.api.CreateOrderRequest;
import com.dan.sagaflow.order.domain.InvalidOrderStatusTransitionException;
import com.dan.sagaflow.order.domain.Order;
import com.dan.sagaflow.order.domain.OrderRepository;
import com.dan.sagaflow.order.domain.OrderStatus;
import com.dan.sagaflow.order.outbox.OutboxEvent;
import com.dan.sagaflow.order.outbox.OutboxEventRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.ActiveProfiles;
import tools.jackson.core.type.TypeReference;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/** 타임아웃 취소: 주문 상태 변경과 ORDER_CANCELLED 기록이 함께 일어난다. (Day 53) */
@SpringBootTest
@ActiveProfiles("test")
class OrderTimeoutTest {

    @Autowired
    OrderService orderService;

    @Autowired
    OrderRepository orderRepository;

    @Autowired
    OutboxEventRepository outboxEventRepository;

    @Autowired
    JsonMapper jsonMapper;

    Order order;

    @BeforeEach
    void setUp() {
        outboxEventRepository.deleteAll();
        orderRepository.deleteAll();
        order = orderService.createOrder(new CreateOrderRequest(1L, 100L, 3, 5_000L));
        outboxEventRepository.deleteAll(); // ORDER_CREATED는 이 테스트의 관심이 아니다.
    }

    @Test
    void 타임아웃이면_주문을_취소하고_ORDER_CANCELLED를_outbox에_기록한다() {
        orderService.timeoutOrder(order.getId());

        assertThat(orderRepository.findById(order.getId()).orElseThrow().getStatus())
                .isEqualTo(OrderStatus.CANCELLED);

        OutboxEvent event = outboxEventRepository.findAll().getFirst();
        assertThat(event.getTopic()).isEqualTo(Topics.ORDER_EVENTS);
        assertThat(event.getAggregateId()).isEqualTo(String.valueOf(order.getId())); // 같은 파티션 -> ORDER_CREATED 뒤에 소비
        assertThat(event.getEventType()).isEqualTo(OrderCancelledPayload.EVENT_TYPE);

        EventEnvelope<JsonNode> envelope =
                jsonMapper.readValue(event.getPayload(), new TypeReference<EventEnvelope<JsonNode>>() {});
        assertThat(jsonMapper.treeToValue(envelope.payload(), OrderCancelledPayload.class))
                .isEqualTo(new OrderCancelledPayload(order.getId(), 100L, 3, OrderCancelledPayload.REASON_TIMEOUT));
    }

    @Test
    void 이미_끝난_주문이면_롤백되어_이벤트도_남지_않는다() {
        orderService.completeOrder(order.getId());

        assertThatThrownBy(() -> orderService.timeoutOrder(order.getId())).isInstanceOf(InvalidOrderStatusTransitionException.class);

        assertThat(orderRepository.findById(order.getId()).orElseThrow().getStatus())
                .isEqualTo(OrderStatus.COMPLETED);
        assertThat(outboxEventRepository.findAll()).isEmpty();
    }
}
