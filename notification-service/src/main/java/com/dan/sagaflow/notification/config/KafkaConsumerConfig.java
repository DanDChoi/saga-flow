package com.dan.sagaflow.notification.config;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.ExponentialBackOffWithMaxRetries;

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
        return new DefaultErrorHandler(kafkaConsumerBackOff);
    }
}
