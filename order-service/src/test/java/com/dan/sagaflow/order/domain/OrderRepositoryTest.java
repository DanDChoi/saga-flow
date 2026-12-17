package com.dan.sagaflow.order.domain;

import static org.assertj.core.api.Assertions.assertThat;

import java.sql.Timestamp;
import java.time.LocalDateTime;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.data.jpa.test.autoconfigure.DataJpaTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.ActiveProfiles;

@DataJpaTest
@ActiveProfiles("test")
class OrderRepositoryTest {

    @Autowired
    OrderRepository orderRepository;

    @Test
    void 주문을_저장하면_CREATED_상태로_ID와_시각이_채워진다() {
        Order saved = orderRepository.saveAndFlush(Order.create(1L, 100L, 2, 20_000L));

        Order found = orderRepository.findById(saved.getId()).orElseThrow();

        assertThat(found.getId()).isNotNull();
        assertThat(found.getStatus()).isEqualTo(OrderStatus.CREATED);
        assertThat(found.getCustomerId()).isEqualTo(1L);
        assertThat(found.getProductId()).isEqualTo(100L);
        assertThat(found.getQuantity()).isEqualTo(2);
        assertThat(found.getTotalAmount()).isEqualTo(20_000L);
        assertThat(found.getCreatedAt()).isNotNull();
        assertThat(found.getUpdatedAt()).isNotNull();
    }

    @Autowired
    JdbcTemplate jdbcTemplate;

    /** createdAt은 저장 시각으로 채워지고 updatable=false라 쿼리로 직접 바꾼다. */
    Order saveCreatedAt(LocalDateTime createdAt, OrderStatus status) {
        Order order = orderRepository.saveAndFlush(Order.create(1L, 100L, 1, 10_000L));
        jdbcTemplate.update("UPDATE orders SET created_at = ?, status = ? WHERE id = ?",
                Timestamp.valueOf(createdAt), status.name(), order.getId());
        return order;
    }

    List<Long> ids(List<Order> orders) {
        return orders.stream().map(Order::getId).toList();
    }

    @Test
    void 기준_시각보다_오래된_CREATED_주문만_타임아웃_대상이다() {
        LocalDateTime cutoff = LocalDateTime.now().minusMinutes(30);
        Order stuck = saveCreatedAt(cutoff.minusMinutes(1), OrderStatus.CREATED);
        saveCreatedAt(cutoff.plusMinutes(1), OrderStatus.CREATED);   // 아직 기다리는 중
        saveCreatedAt(cutoff.minusHours(1), OrderStatus.COMPLETED);  // 이미 끝난 Saga
        saveCreatedAt(cutoff.minusHours(1), OrderStatus.CANCELLED);

        assertThat(ids(orderRepository.findTimedOutForUpdate(cutoff, 100))).containsExactly(stuck.getId());
    }

    @Test
    void 오래된_것부터_limit개만_가져온다() {
        LocalDateTime cutoff = LocalDateTime.now().minusMinutes(30);
        Order first = saveCreatedAt(cutoff.minusHours(3), OrderStatus.CREATED);
        Order second = saveCreatedAt(cutoff.minusHours(2), OrderStatus.CREATED);
        saveCreatedAt(cutoff.minusHours(1), OrderStatus.CREATED);

        assertThat(ids(orderRepository.findTimedOutForUpdate(cutoff, 2)))
                .containsExactly(first.getId(), second.getId());
    }
}
