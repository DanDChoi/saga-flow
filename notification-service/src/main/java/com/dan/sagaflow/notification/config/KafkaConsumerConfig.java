package com.dan.sagaflow.notification.config;

import org.apache.kafka.common.TopicPartition;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.ExponentialBackOffWithMaxRetries;
import tools.jackson.core.JacksonException;

/**
 * 컨슈머 재시도 정책. 리스너가 예외를 던지면 같은 메시지를 백오프 간격을 두고 다시 처리해 본다.
 *
 * <p>일시적인 장애(DB 연결 순간 끊김, 락 경합 등)는 잠시 뒤 다시 하면 대개 성공하기 때문이다.
 * 기본 설정: 최초 실패 후 최대 3번 재시도, 간격 0.5초 -> 1초 -> 2초.
 *
 * <p>재시도를 모두 소진했거나 재시도 불가로 분류된 메시지는 로그만 남기고 버리지 않고 DLQ(Dead Letter Queue) 토픽에 보낸다.
 * DLQ 토픽 이름은 "원본토픽.컨슈머그룹.DLT"다. 서비스마다 실패한 메시지를 따로 모아야 어느 서비스의 처리가 실패했는지 구분되고
 * 그 서비스만 골라 재처리할 수 있다.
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

    /**
     * 실패한 메시지를 DLQ 토픽으로 보낸다. 원본 value와 key를 그대로 보내고, 실패 사유(예외 클래스, 메시지, 스택트레이스)와
     * 원본 위치(토픽/파티션/offset/컨슈머 그룹)는 헤더에 담긴다.
     *
     * <p>파티션을 -1(미지정)로 두는 이유: 기본값은 원본과 같은 파티션 번호로 보내는데, DLQ 토픽의 파티션이 더 적으면 전송이 실패한다.
     */
    @Bean
    public DeadLetterPublishingRecoverer kafkaDeadLetterRecoverer(
            KafkaTemplate<String, String> kafkaTemplate,
            @Value("${spring.kafka.consumer.group-id}") String groupId) {
        return new DeadLetterPublishingRecoverer(kafkaTemplate,
                (record, exception) -> new TopicPartition(record.topic() + "." + groupId + ".DLT", -1));
    }

    @Bean
    public DefaultErrorHandler kafkaConsumerErrorHandler(DeadLetterPublishingRecoverer kafkaDeadLetterRecoverer,
                                                         ExponentialBackOffWithMaxRetries kafkaConsumerBackOff) {
        DefaultErrorHandler errorHandler = new DefaultErrorHandler(kafkaDeadLetterRecoverer, kafkaConsumerBackOff);
        // 다시 해도 결과가 같은 "영구적인" 실패는 재시도하지 않고 바로 포기한다.
        //  - JacksonException: JSON 형식이 깨졌거나 필수 필드가 없는 메시지. 몇 번을 읽어도 똑같이 실패한다.
        //  - IllegalArgumentException: 값 자체가 잘못된 요청 (예: 수량이 0 이하).
        // 이 외의 예외(DB 연결 끊김, 락 경합 등)는 일시적일 수 있어 기본대로 재시도한다.
        // 역직렬화/메시지 변환 오류 등 Spring Kafka가 기본으로 재시도하지 않는 예외도 그대로 유지된다.
        errorHandler.addNotRetryableExceptions(JacksonException.class, IllegalArgumentException.class);
        return errorHandler;
    }
}
