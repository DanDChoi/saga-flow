package com.dan.sagaflow.notification.config;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.nio.charset.StandardCharsets;
import java.util.concurrent.CompletableFuture;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.support.SendResult;

/**
 * 재시도를 포기한 메시지가 DLQ 토픽으로 실패 사유와 함께 보내지는지 확인한다.
 *
 * <p>다른 서비스와 달리 스프링 컨텍스트 없이 설정 클래스를 직접 호출한다. 이 서비스는 리스너에 @RetryableTopic을 쓰는데,
 * 컨텍스트 안의 KafkaTemplate을 목으로 바꾸면 재시도 토픽 구성이 그 템플릿을 찾지 못해 컨텍스트가 뜨지 않는다.
 */
@SuppressWarnings({"unchecked", "rawtypes"})
class DeadLetterTest {

    KafkaTemplate<String, String> kafkaTemplate = mock(KafkaTemplate.class);

    DeadLetterPublishingRecoverer recoverer =
            new KafkaConsumerConfig().kafkaDeadLetterRecoverer(kafkaTemplate, "notification-service");

    @Test
    void 실패한_메시지는_토픽_컨슈머그룹_DLT로_원본_그대로_보내고_실패_사유를_헤더에_담는다() {
        when(kafkaTemplate.send(any(ProducerRecord.class)))
                .thenReturn(CompletableFuture.completedFuture(mock(SendResult.class, RETURNS_DEEP_STUBS)));
        ConsumerRecord<String, String> failed = new ConsumerRecord<>("inventory-events", 0, 42L, "7", "{깨진 JSON");

        recoverer.accept(failed, new IllegalStateException("처리 실패"));

        ArgumentCaptor<ProducerRecord> captor = ArgumentCaptor.forClass(ProducerRecord.class);
        verify(kafkaTemplate).send(captor.capture());
        ProducerRecord<String, String> dead = captor.getValue();

        assertThat(dead.topic()).isEqualTo("inventory-events.notification-service.DLT");
        assertThat(dead.partition()).isNull(); // 원본 파티션 번호에 묶이지 않는다
        assertThat(dead.key()).isEqualTo("7");
        assertThat(dead.value()).isEqualTo("{깨진 JSON");
        assertThat(header(dead, "kafka_dlt-exception-message")).contains("처리 실패");
        assertThat(header(dead, "kafka_dlt-original-topic")).isEqualTo("inventory-events");
    }

    private static String header(ProducerRecord<?, ?> record, String name) {
        var header = record.headers().lastHeader(name);
        return header == null ? null : new String(header.value(), StandardCharsets.UTF_8);
    }
}
