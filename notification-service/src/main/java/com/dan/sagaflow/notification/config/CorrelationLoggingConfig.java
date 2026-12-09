package com.dan.sagaflow.notification.config;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.MDC;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.listener.RecordInterceptor;

/**
 * 메시지를 처리하는 동안 로그에 주문 ID를 붙인다 (correlationId).
 *
 * <p>모든 이벤트의 Kafka 키는 orderId이므로 키를 그대로 MDC의 "orderId"에 넣는다. 로그 패턴(`%X{orderId}`)이 이 값을 찍어
 * 서비스 네 개의 로그를 같은 주문 ID로 grep하면 한 주문의 흐름이 이어서 보인다.
 * Spring Boot는 RecordInterceptor 빈을 기본 리스너 컨테이너에 자동으로 붙여 준다.
 */
@Configuration
public class CorrelationLoggingConfig {

    static final String MDC_KEY = "orderId";

    @Bean
    public RecordInterceptor<Object, Object> correlationRecordInterceptor() {
        return new RecordInterceptor<>() {
            @Override
            public ConsumerRecord<Object, Object> intercept(ConsumerRecord<Object, Object> record,
                                                             Consumer<Object, Object> consumer) {
                if (record.key() != null) {
                    MDC.put(MDC_KEY, String.valueOf(record.key()));
                }
                return record;
            }

            @Override
            public void afterRecord(ConsumerRecord<Object, Object> record, Consumer<Object, Object> consumer) {
                MDC.remove(MDC_KEY);
            }
        };
    }
}
