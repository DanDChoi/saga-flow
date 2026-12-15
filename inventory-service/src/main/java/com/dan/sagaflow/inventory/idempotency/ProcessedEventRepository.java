package com.dan.sagaflow.inventory.idempotency;

import java.time.LocalDateTime;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

public interface ProcessedEventRepository extends JpaRepository<ProcessedEvent, String> {

    /**
     * 처리한 지 오래된 기록을 오래된 것부터 최대 limit개 지우고 지운 개수를 돌려준다.
     *
     * <p>이 기록은 "이 이벤트는 이미 처리했다"는 증거라서, 지우고 나서 같은 이벤트가 다시 오면 중복 처리가 일어난다.
     * 그러니 다시 올 수 있는 기간보다 충분히 오래 보관한 뒤에만 지워야 한다. (ProcessedEventCleaner 참고)
     * limit과 SKIP LOCKED의 이유는 OutboxEventRepository.deletePublishedBefore와 같다. 트랜잭션 안에서 호출한다.
     */
    @Modifying
    @Query(value = """
            DELETE FROM processed_event
            WHERE event_id IN (
                SELECT event_id FROM processed_event
                WHERE processed_at < :cutoff
                ORDER BY processed_at
                LIMIT :limit
                FOR UPDATE SKIP LOCKED
            )
            """, nativeQuery = true)
    int deleteProcessedBefore(@Param("cutoff") LocalDateTime cutoff, @Param("limit") int limit);
}
