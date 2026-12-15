package com.dan.sagaflow.inventory.idempotency;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.sql.Timestamp;
import java.time.LocalDateTime;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.data.jpa.test.autoconfigure.DataJpaTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

@DataJpaTest
@ActiveProfiles("test")
class ProcessedEventCleanerTest {

    @Autowired
    ProcessedEventRepository processedEventRepository;

    @Autowired
    PlatformTransactionManager transactionManager;

    ProcessedEventCleaner cleaner(long retentionDays, int batchSize) {
        return new ProcessedEventCleaner(processedEventRepository, new TransactionTemplate(transactionManager),
                retentionDays, batchSize);
    }

    @Autowired
    JdbcTemplate jdbcTemplate;

    void save(String eventId, LocalDateTime processedAt) {
        processedEventRepository.saveAndFlush(new ProcessedEvent(eventId, "ORDER_CREATED"));
        // processedAt은 저장 시각으로 자동 채워지고 updatable=false라 쿼리로 직접 바꾼다.
        jdbcTemplate.update("UPDATE processed_event SET processed_at = ? WHERE event_id = ?",
                Timestamp.valueOf(processedAt), eventId);
    }

    @Test
    void 보관_기간이_지난_기록만_지운다() {
        save("old", LocalDateTime.now().minusDays(15));
        save("recent", LocalDateTime.now().minusDays(13));

        cleaner(14, 100).cleanup();

        assertThat(processedEventRepository.findAll()).extracting(ProcessedEvent::getEventId)
                .containsExactly("recent");
    }

    @Test
    void 배치보다_많아도_한_번의_실행에서_모두_지운다() {
        for (int i = 1; i <= 7; i++) {
            save("old-" + i, LocalDateTime.now().minusDays(30));
        }
        save("recent", LocalDateTime.now());

        cleaner(14, 3).cleanup();

        assertThat(processedEventRepository.findAll()).extracting(ProcessedEvent::getEventId)
                .containsExactly("recent");
    }

    @Test
    void 보관_기간이_Kafka_토픽_retention_이하이면_기동할_수_없다() {
        assertThatThrownBy(() -> cleaner(7, 100))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("retention");
        assertThatThrownBy(() -> cleaner(1, 100)).isInstanceOf(IllegalArgumentException.class);
        cleaner(8, 100); // 7일보다 길면 통과
    }
}
