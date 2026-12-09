package com.dan.sagaflow.notification.config;

import static org.assertj.core.api.Assertions.assertThat;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.slf4j.MDC;
import org.springframework.kafka.listener.RecordInterceptor;

class CorrelationLoggingConfigTest {

    private final RecordInterceptor<Object, Object> interceptor =
            new CorrelationLoggingConfig().correlationRecordInterceptor();

    @Test
    void 메시지_키를_orderId로_MDC에_넣고_처리가_끝나면_지운다() {
        ConsumerRecord<Object, Object> record = new ConsumerRecord<>("order-events", 0, 0L, "42", "{}");

        interceptor.intercept(record, null);
        assertThat(MDC.get("orderId")).isEqualTo("42");

        interceptor.afterRecord(record, null);
        assertThat(MDC.get("orderId")).isNull();
    }
}
