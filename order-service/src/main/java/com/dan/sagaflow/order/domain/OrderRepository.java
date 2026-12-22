package com.dan.sagaflow.order.domain;

import java.time.LocalDateTime;
import java.util.List;
import java.util.Optional;
import jakarta.persistence.LockModeType;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Lock;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

public interface OrderRepository extends JpaRepository<Order, Long> {

    Optional<Order> findByIdempotencyKey(String idempotencyKey);

    /**
     * 주문을 읽으면서 행 잠금(SELECT ... FOR UPDATE)을 건다. (Day 54)
     *
     * <p>상태를 바꾸는 모든 경로(결과 이벤트로 완료/취소, 타임아웃 취소)가 이걸로 읽어야 한다.
     * 잠금 없이 읽으면 두 트랜잭션이 둘 다 CREATED를 보고 각자 다른 최종 상태로 덮어쓸 수 있다(lost update).
     * 예: 타임아웃이 CANCELLED + ORDER_CANCELLED를 커밋한 직후, 먼저 CREATED를 읽어 둔 결제 완료 처리가 COMPLETED로 덮어씀.
     * 잠금을 걸면 늦은 쪽은 앞 트랜잭션이 끝날 때까지 기다렸다가 바뀐 상태를 보고 판단한다.
     */
    @Lock(LockModeType.PESSIMISTIC_WRITE)
    @Query("SELECT o FROM Order o WHERE o.id = :id")
    Optional<Order> findByIdForUpdate(@Param("id") Long id);

    /**
     * Saga가 끝나지 않은 채(CREATED) cutoff보다 오래된 주문을 오래된 것부터 최대 limit개 가져오면서 행 잠금을 건다. (Day 51)
     *
     * <p>재고/결제 결과 이벤트가 영영 오지 않으면 주문은 CREATED에 멈춘다. 이런 주문을 찾아 타임아웃으로 취소하기 위한 조회다.
     * 최종 상태(COMPLETED/CANCELLED)인 주문은 대상이 아니다.
     * SKIP LOCKED: 다른 트랜잭션이 잠근 주문은 기다리지 않고 건너뛴다.
     * 잠금은 트랜잭션이 끝날 때 풀리므로 트랜잭션 안에서 호출해야 한다. 조회 트랜잭션이 끝난 뒤의 중복 처리는
     * {@code OrderService.timeoutOrder}가 잠금을 다시 걸고 상태를 확인해 막는다.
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
