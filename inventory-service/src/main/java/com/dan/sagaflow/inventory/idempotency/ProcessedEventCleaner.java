package com.dan.sagaflow.inventory.idempotency;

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
 * 오래된 processed_event(멱등성 기록)를 주기적으로 지운다.
 *
 * <p>outbox와 달리 이 기록은 아무 때나 지울 수 없다. 기록이 없으면 같은 이벤트가 다시 왔을 때 처음 보는 이벤트로 알고
 * 한 번 더 처리해 버린다(재고 이중 차감 등). 같은 이벤트가 다시 올 수 있는 것은 Kafka 토픽에 그 메시지가 남아 있는 동안
 * (offset을 되감거나 리밸런싱·장애로 다시 읽을 때)과 릴레이 재발행 직후뿐이다. 그래서
 *
 * <p><b>보관 기간 > 토픽 retention</b> 이어야 한다. Kafka 기본 retention은 7일이므로 보관 기간은 7일보다 길어야 하고,
 * 기본값은 14일이다. 토픽 retention을 늘렸다면 이 값도 그보다 길게 올려야 한다. 안전하지 않은 값으로 기동하는 것을 막으려고
 * 최소값 이하이면 생성 시점에 예외를 던진다.
 */
@Component
@ConditionalOnProperty(name = "processed-event.cleanup.enabled", havingValue = "true", matchIfMissing = true)
public class ProcessedEventCleaner {

    private static final Logger log = LoggerFactory.getLogger(ProcessedEventCleaner.class);

    /** Kafka 브로커 기본 retention(log.retention.hours=168). 보관 기간은 이보다 길어야 한다. */
    static final long KAFKA_DEFAULT_RETENTION_DAYS = 7;

    private final ProcessedEventRepository processedEventRepository;
    private final TransactionTemplate transactionTemplate;
    private final Duration retention;
    private final int batchSize;

    public ProcessedEventCleaner(ProcessedEventRepository processedEventRepository,
                                 TransactionTemplate transactionTemplate,
                                 @Value("${processed-event.cleanup.retention-days:14}") long retentionDays,
                                 @Value("${processed-event.cleanup.batch-size:1000}") int batchSize) {
        if (retentionDays <= KAFKA_DEFAULT_RETENTION_DAYS) {
            throw new IllegalArgumentException("processed-event 보관 기간(" + retentionDays + "일)은 Kafka 토픽 retention("
                    + KAFKA_DEFAULT_RETENTION_DAYS + "일)보다 길어야 한다. 짧으면 재전달된 이벤트가 중복 처리된다.");
        }
        this.processedEventRepository = processedEventRepository;
        this.transactionTemplate = transactionTemplate;
        this.retention = Duration.ofDays(retentionDays);
        this.batchSize = batchSize;
    }

    /** 기본 1시간마다. 시작 직후 바로 돌지 않고 한 주기 기다린다. */
    @Scheduled(fixedDelayString = "${processed-event.cleanup.interval-ms:3600000}",
            initialDelayString = "${processed-event.cleanup.interval-ms:3600000}")
    public void cleanup() {
        LocalDateTime cutoff = LocalDateTime.now().minus(retention);
        int total = 0;
        int deleted;
        do {
            Integer result = transactionTemplate.execute(status ->
                    processedEventRepository.deleteProcessedBefore(cutoff, batchSize));
            deleted = result == null ? 0 : result;
            total += deleted;
        } while (deleted == batchSize);
        if (total > 0) {
            log.info("오래된 processed_event 정리 deleted={} retention={}", total, retention);
        }
    }
}
