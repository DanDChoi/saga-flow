package com.dan.sagaflow.order.application;

import static org.assertj.core.api.Assertions.assertThat;

import com.dan.sagaflow.common.event.EventEnvelope;
import com.dan.sagaflow.common.event.OrderCancelledPayload;
import com.dan.sagaflow.common.event.Topics;
import com.dan.sagaflow.order.api.CreateOrderRequest;
import com.dan.sagaflow.order.domain.Order;
import com.dan.sagaflow.order.domain.OrderRepository;
import com.dan.sagaflow.order.domain.OrderStatus;
import com.dan.sagaflow.order.outbox.OutboxEvent;
import com.dan.sagaflow.order.outbox.OutboxEventRepository;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.transaction.support.TransactionTemplate;
import tools.jackson.core.type.TypeReference;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/** 타임아웃 취소: 주문 상태 변경과 ORDER_CANCELLED 기록이 함께 일어난다(Day 53). 결과 이벤트와의 경합(Day 54). */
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

    @Autowired
    TransactionTemplate transactionTemplate;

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
    void 이미_끝난_주문이면_예외_없이_건너뛰고_이벤트도_내지_않는다() {
        orderService.completeOrder(order.getId()); // 조회 후 취소 전에 결제 완료가 먼저 처리된 상황

        boolean cancelled = orderService.timeoutOrder(order.getId());

        assertThat(cancelled).isFalse();
        assertThat(orderRepository.findById(order.getId()).orElseThrow().getStatus())
                .isEqualTo(OrderStatus.COMPLETED);
        assertThat(outboxEventRepository.findAll()).isEmpty();
    }

    @Test
    void 없는_주문이면_예외_없이_건너뛴다() {
        assertThat(orderService.timeoutOrder(-1L)).isFalse();
        assertThat(outboxEventRepository.findAll()).isEmpty();
    }

    @Test
    void 타임아웃_취소가_커밋되기를_기다린_결제_완료는_주문을_덮어쓰지_못한다() throws Exception {
        CountDownLatch timeoutDone = new CountDownLatch(1);
        CountDownLatch commitTimeout = new CountDownLatch(1);

        // 트랜잭션 A: 타임아웃 취소를 하고 커밋하지 않은 채 잠금을 쥐고 있다.
        CompletableFuture<Boolean> timeout = CompletableFuture.supplyAsync(() ->
                transactionTemplate.execute(status -> {
                    boolean result = orderService.timeoutOrder(order.getId());
                    timeoutDone.countDown();
                    await(commitTimeout);
                    return result;
                }));
        assertThat(timeoutDone.await(10, TimeUnit.SECONDS)).isTrue();

        // 트랜잭션 B: 같은 주문에 결제 완료 처리. A의 잠금이 풀릴 때까지 기다려야 한다.
        CompletableFuture<Void> complete = CompletableFuture.runAsync(() -> orderService.completeOrder(order.getId()));
        Thread.sleep(300);
        assertThat(complete).isNotDone();

        commitTimeout.countDown();
        assertThat(timeout.get(10, TimeUnit.SECONDS)).isTrue();
        complete.get(10, TimeUnit.SECONDS);

        // B는 A가 커밋한 CANCELLED를 보고 전이를 무시한다. 잠금이 없으면 COMPLETED로 덮어써 이벤트와 상태가 어긋난다.
        assertThat(orderRepository.findById(order.getId()).orElseThrow().getStatus())
                .isEqualTo(OrderStatus.CANCELLED);
        assertThat(outboxEventRepository.findAll()).extracting(OutboxEvent::getEventType)
                .containsExactly(OrderCancelledPayload.EVENT_TYPE);
    }

    private static void await(CountDownLatch latch) {
        try {
            latch.await(10, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
