package com.dan.sagaflow.notification.config;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.ExponentialBackOffWithMaxRetries;
import tools.jackson.core.JacksonException;

/**
 * 컨슈머 재시도 정책. 리스너가 예외를 던지면 같은 메시지를 백오프 간격을 두고 다시 처리해 본다.
 *
 * <p>일시적인 장애(DB 연결 순간 끊김, 락 경합 등)는 잠시 뒤 다시 하면 대개 성공하기 때문이다.
 * 기본 설정: 최초 실패 후 최대 3번 재시도, 간격 0.5초 -> 1초 -> 2초. (모두 실패하면 그 메시지는 포기한다)
 *
 * <p>Spring Boot는 CommonErrorHandler 빈이 있으면 기본 리스너 컨테이너에 자동으로 붙여 준다.
 * 이 방식의 재시도는 해당 파티션의 다음 메시지를 막고 기다리는 "블로킹 재시도"다. (Day 40에서 비교)
 */
@Configuration
public class KafkaConsumerConfig {

    @Bean
    public ExponentialBackOffWithMaxRetries kafkaConsumerBackOff(
            @Value("${kafka.consumer.retry.max-retries:3}") int maxRetries,
            @Value("${kafka.consumer.retry.initial-interval-ms:500}") long initialIntervalMs,
            @Value("${kafka.consumer.retry.multiplier:2.0}") double multiplier,
            @Value("${kafka.consumer.retry.max-interval-ms:5000}") long maxIntervalMs) {
        ExponentialBackOffWithMaxRetries backOff = new ExponentialBackOffWithMaxRetries(maxRetries);
        backOff.setInitialInterval(initialIntervalMs);
        backOff.setMultiplier(multiplier);
        backOff.setMaxInterval(maxIntervalMs);
        return backOff;
    }

    @Bean
    public DefaultErrorHandler kafkaConsumerErrorHandler(ExponentialBackOffWithMaxRetries kafkaConsumerBackOff) {
        DefaultErrorHandler errorHandler = new DefaultErrorHandler(kafkaConsumerBackOff);
        // 다시 해도 결과가 같은 "영구적인" 실패는 재시도하지 않고 바로 포기한다.
        //  - JacksonException: JSON 형식이 깨졌거나 필수 필드가 없는 메시지. 몇 번을 읽어도 똑같이 실패한다.
        //  - IllegalArgumentException: 값 자체가 잘못된 요청 (예: 수량이 0 이하).
        // 이 외의 예외(DB 연결 끊김, 락 경합 등)는 일시적일 수 있어 기본대로 재시도한다.
        // 역직렬화/메시지 변환 오류 등 Spring Kafka가 기본으로 재시도하지 않는 예외도 그대로 유지된다.
        errorHandler.addNotRetryableExceptions(JacksonException.class, IllegalArgumentException.class);
        return errorHandler;
    }
}
