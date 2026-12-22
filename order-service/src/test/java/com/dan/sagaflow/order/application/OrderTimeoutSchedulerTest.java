package com.dan.sagaflow.order.application;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.doThrow;

import com.dan.sagaflow.order.api.CreateOrderRequest;
import com.dan.sagaflow.order.domain.Order;
import com.dan.sagaflow.order.domain.OrderRepository;
import com.dan.sagaflow.order.domain.OrderStatus;
import com.dan.sagaflow.order.outbox.OutboxEventRepository;
import java.sql.Timestamp;
import java.time.LocalDateTime;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import org.springframework.transaction.support.TransactionTemplate;

/** 타임아웃 스케줄러: 오래된 CREATED 주문만 취소하고, 한 건의 실패가 다른 주문을 막지 않는다. (Day 55) */
@SpringBootTest
@ActiveProfiles("test")
class OrderTimeoutSchedulerTest {

    @MockitoSpyBean
    OrderService orderService;

    @Autowired
    OrderRepository orderRepository;

    @Autowired
    OutboxEventRepository outboxEventRepository;

    @Autowired
    TransactionTemplate transactionTemplate;

    @Autowired
    JdbcTemplate jdbcTemplate;

    OrderTimeoutScheduler scheduler;

    @BeforeEach
    void setUp() {
        outboxEventRepository.deleteAll();
        orderRepository.deleteAll();
        scheduler = new OrderTimeoutScheduler(orderRepository, orderService, transactionTemplate, 300, 100);
    }

    Order createOrder(int ageSeconds) {
        Order order = orderService.createOrder(new CreateOrderRequest(1L, 100L, 1, 5_000L));
        jdbcTemplate.update("UPDATE orders SET created_at = ? WHERE id = ?",
                Timestamp.valueOf(LocalDateTime.now().minusSeconds(ageSeconds)), order.getId());
        outboxEventRepository.deleteAll(); // ORDER_CREATED는 이 테스트의 관심이 아니다.
        return order;
    }

    OrderStatus statusOf(Order order) {
        return orderRepository.findById(order.getId()).orElseThrow().getStatus();
    }

    @Test
    void 타임아웃이_지난_주문만_취소한다() {
        Order old = createOrder(600);
        Order recent = createOrder(10);

        scheduler.cancelTimedOutOrders();

        assertThat(statusOf(old)).isEqualTo(OrderStatus.CANCELLED);
        assertThat(statusOf(recent)).isEqualTo(OrderStatus.CREATED);
        assertThat(outboxEventRepository.findAll()).hasSize(1);
    }

    @Test
    void 한_주문이_실패해도_나머지는_취소한다() {
        Order failing = createOrder(600);
        Order next = createOrder(600);
        doThrow(new IllegalStateException("boom")).when(orderService).timeoutOrder(failing.getId());

        scheduler.cancelTimedOutOrders();

        assertThat(statusOf(failing)).isEqualTo(OrderStatus.CREATED);
        assertThat(statusOf(next)).isEqualTo(OrderStatus.CANCELLED);
    }
}
