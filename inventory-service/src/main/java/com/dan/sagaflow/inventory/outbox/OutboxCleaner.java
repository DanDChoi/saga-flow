package com.dan.sagaflow.inventory.outbox;

import java.time.Duration;
import java.time.LocalDateTime;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * 발행이 끝난 지 오래된 outbox 행을 주기적으로 지운다.
 *
 * <p>outbox는 "발행 대기열"이라 발행이 끝난 행은 쓸모가 없는데, 그대로 두면 테이블이 계속 커져 릴레이의 조회도 느려진다.
 * 다만 바로 지우지 않고 보관 기간(retention) 동안은 남겨 둔다. 장애 때 "이 이벤트가 정말 나갔나"를 확인할 수 있어야 하기 때문이다.
 *
 * <p>한 번에 batchSize개씩 별도 트랜잭션으로 지우고, 가득 찼으면 이어서 계속 지운다. (릴레이와 같은 방식)
 * 여러 인스턴스가 동시에 돌아도 SKIP LOCKED 덕분에 서로 다른 행을 지운다.
 */
@Component
@ConditionalOnProperty(name = "outbox.cleanup.enabled", havingValue = "true", matchIfMissing = true)
public class OutboxCleaner {

    private static final Logger log = LoggerFactory.getLogger(OutboxCleaner.class);

    private final OutboxEventRepository outboxEventRepository;
    private final TransactionTemplate transactionTemplate;
    private final Duration retention;
    private final int batchSize;

    public OutboxCleaner(OutboxEventRepository outboxEventRepository,
                         TransactionTemplate transactionTemplate,
                         @Value("${outbox.cleanup.retention-days:7}") long retentionDays,
                         @Value("${outbox.cleanup.batch-size:1000}") int batchSize) {
        this.outboxEventRepository = outboxEventRepository;
        this.transactionTemplate = transactionTemplate;
        this.retention = Duration.ofDays(retentionDays);
        this.batchSize = batchSize;
    }

    /** 기본 1시간마다. 시작 직후 바로 돌지 않고 한 주기 기다린다. */
    @Scheduled(fixedDelayString = "${outbox.cleanup.interval-ms:3600000}",
            initialDelayString = "${outbox.cleanup.interval-ms:3600000}")
    public void cleanup() {
        LocalDateTime cutoff = LocalDateTime.now().minus(retention);
        int total = 0;
        int deleted;
        do {
            Integer result = transactionTemplate.execute(status ->
                    outboxEventRepository.deletePublishedBefore(cutoff, batchSize));
            deleted = result == null ? 0 : result;
            total += deleted;
        } while (deleted == batchSize);
        if (total > 0) {
            log.info("발행 완료된 outbox 행 정리 deleted={} retention={}", total, retention);
        }
    }
}
