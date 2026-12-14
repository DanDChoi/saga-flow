package com.dan.sagaflow.inventory.outbox;

import java.time.LocalDateTime;
import java.util.List;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

public interface OutboxEventRepository extends JpaRepository<OutboxEvent, Long> {

    /**
     * 미발행 행을 오래된 것부터 최대 limit개 가져오면서 행 잠금을 건다.
     *
     * <p>SKIP LOCKED: 다른 릴레이 인스턴스가 이미 잠근 행은 기다리지 않고 건너뛴다.
     * 그래서 릴레이가 여러 개 떠 있어도 같은 행을 중복 발행하지 않고 서로 다른 행을 나눠 처리한다.
     * 잠금은 트랜잭션이 끝날 때 풀리므로 반드시 트랜잭션 안에서 호출해야 한다.
     */
    @Query(value = """
            SELECT * FROM outbox_event
            WHERE published_at IS NULL
            ORDER BY id
            LIMIT :limit
            FOR UPDATE SKIP LOCKED
            """, nativeQuery = true)
    List<OutboxEvent> findPendingForUpdate(@Param("limit") int limit);

    /**
     * 발행이 끝난 지 오래된 행을 오래된 것부터 최대 limit개 지우고 지운 개수를 돌려준다. (판별은 publishedAt 기준)
     *
     * <p>반드시 "발행 완료(publishedAt이 있음)"인 행만 지운다. 미발행 행은 아직 Kafka로 나가지 않은 이벤트라
     * 아무리 오래됐어도 지우면 이벤트가 영영 사라진다. 기준은 생성 시각이 아니라 발행 시각이다.
     * limit으로 끊는 이유는 한 번에 수십만 행을 지우다 트랜잭션과 잠금이 길어지는 것을 막기 위해서다.
     * SKIP LOCKED: 정리 작업이 여러 인스턴스에서 동시에 돌아도 서로 다른 행을 지우고, 릴레이가 잠근 행은 건드리지 않는다.
     * 트랜잭션 안에서 호출해야 한다.
     */
    @Modifying
    @Query(value = """
            DELETE FROM outbox_event
            WHERE id IN (
                SELECT id FROM outbox_event
                WHERE published_at IS NOT NULL AND published_at < :cutoff
                ORDER BY id
                LIMIT :limit
                FOR UPDATE SKIP LOCKED
            )
            """, nativeQuery = true)
    int deletePublishedBefore(@Param("cutoff") LocalDateTime cutoff, @Param("limit") int limit);
}
