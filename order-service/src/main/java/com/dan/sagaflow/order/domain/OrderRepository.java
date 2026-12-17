package com.dan.sagaflow.order.domain;

import java.time.LocalDateTime;
import java.util.List;
import java.util.Optional;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

public interface OrderRepository extends JpaRepository<Order, Long> {

    Optional<Order> findByIdempotencyKey(String idempotencyKey);

    /**
     * Saga가 끝나지 않은 채(CREATED) cutoff보다 오래된 주문을 오래된 것부터 최대 limit개 가져오면서 행 잠금을 건다. (Day 51)
     *
     * <p>재고/결제 결과 이벤트가 영영 오지 않으면 주문은 CREATED에 멈춘다. 이런 주문을 찾아 타임아웃으로 취소하기 위한 조회다.
     * 최종 상태(COMPLETED/CANCELLED)인 주문은 대상이 아니다.
     * SKIP LOCKED: 타임아웃 작업이 여러 인스턴스에서 돌아도 같은 주문을 두 번 처리하지 않는다.
     * 잠금은 트랜잭션이 끝날 때 풀리므로 트랜잭션 안에서 호출해야 한다.
     */
    @Query(value = """
            SELECT * FROM orders
            WHERE status = 'CREATED' AND created_at < :cutoff
            ORDER BY id
            LIMIT :limit
            FOR UPDATE SKIP LOCKED
            """, nativeQuery = true)
    List<Order> findTimedOutForUpdate(@Param("cutoff") LocalDateTime cutoff, @Param("limit") int limit);
}
