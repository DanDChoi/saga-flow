package com.dan.sagaflow.inventory.outbox;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.LocalDateTime;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.data.jpa.test.autoconfigure.DataJpaTest;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

@DataJpaTest
@ActiveProfiles("test")
class OutboxCleanerTest {

    @Autowired
    OutboxEventRepository outboxEventRepository;

    @Autowired
    PlatformTransactionManager transactionManager;

    OutboxCleaner cleaner(long retentionDays, int batchSize) {
        return new OutboxCleaner(outboxEventRepository, new TransactionTemplate(transactionManager),
                retentionDays, batchSize);
    }

    OutboxEvent save(String eventId, LocalDateTime publishedAt) {
        OutboxEvent event = outboxEventRepository.saveAndFlush(
                new OutboxEvent(eventId, "inventory-events", "1", "ORDER_CREATED", "{}"));
        ReflectionTestUtils.setField(event, "publishedAt", publishedAt);
        return outboxEventRepository.saveAndFlush(event);
    }

    @Test
    void 보관_기간이_지난_발행_완료_행만_지운다() {
        save("old", LocalDateTime.now().minusDays(8));
        save("recent", LocalDateTime.now().minusDays(6));
        save("pending", null);

        cleaner(7, 100).cleanup();

        assertThat(outboxEventRepository.findAll()).extracting(OutboxEvent::getEventId)
                .containsExactlyInAnyOrder("recent", "pending");
    }

    @Test
    void 배치보다_많아도_한_번의_실행에서_모두_지운다() {
        for (int i = 1; i <= 7; i++) {
            save("old-" + i, LocalDateTime.now().minusDays(30));
        }
        save("pending", null);

        cleaner(7, 3).cleanup();

        assertThat(outboxEventRepository.findAll()).extracting(OutboxEvent::getEventId).containsExactly("pending");
    }
}
