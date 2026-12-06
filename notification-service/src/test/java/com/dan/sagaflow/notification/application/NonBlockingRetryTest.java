package com.dan.sagaflow.notification.application;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.Arrays;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.dao.CannotAcquireLockException;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.ListenerExecutionFailedException;
import org.springframework.kafka.retrytopic.DestinationTopicResolver;
import org.springframework.test.context.ActiveProfiles;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.json.JsonMapper;

/**
 * 비차단 재시도 토픽 구성이 의도대로 만들어졌는지 확인한다. 브로커 없이, 프레임워크가 만든 라우팅 규칙을 직접 물어본다.
 * 메시지 하나가 실패할 때 어느 토픽으로 넘어가는지가 핵심이다: 원본 -> 1초 재시도 -> 2초 재시도 -> 4초 재시도 -> DLT.
 * (재시도 토픽 이름 끝의 숫자는 그 토픽의 재시도 대기 시간(ms)이다.)
 */
@SpringBootTest
@ActiveProfiles("test")
class NonBlockingRetryTest {

    static final String LISTENER_ID = "notification-events";
    static final String MAIN = "payment-events";
    static final String RETRY_1S = "payment-events-notification-service-retry-1000";
    static final String RETRY_2S = "payment-events-notification-service-retry-2000";
    static final String RETRY_4S = "payment-events-notification-service-retry-4000";
    static final String DLT = "payment-events.notification-service.DLT";

    @Autowired
    DestinationTopicResolver resolver;

    @Autowired
    KafkaListenerEndpointRegistry registry;

    String next(String fromTopic, int attempt, Exception exception) {
        return resolver.resolveDestinationTopic(LISTENER_ID, fromTopic, attempt, exception, System.currentTimeMillis())
                .getDestinationName();
    }

    long delayOf(String fromTopic, int attempt, Exception exception) {
        return resolver.resolveDestinationTopic(LISTENER_ID, fromTopic, attempt, exception, System.currentTimeMillis())
                .getDestinationDelay();
    }

    Exception listenerFailure(Throwable cause) {
        return new ListenerExecutionFailedException("리스너 실패", cause);
    }

    @Test
    void 일시적_장애는_재시도_토픽을_차례로_거쳐_마지막에_DLT로_간다() {
        Exception failure = listenerFailure(new CannotAcquireLockException("락 경합"));

        assertThat(next(MAIN, 1, failure)).isEqualTo(RETRY_1S);
        assertThat(next(RETRY_1S, 2, failure)).isEqualTo(RETRY_2S);
        assertThat(next(RETRY_2S, 3, failure)).isEqualTo(RETRY_4S);
        assertThat(next(RETRY_4S, 4, failure)).isEqualTo(DLT); // 4번 시도 후 포기
    }

    @Test
    void 재시도해도_소용없는_예외는_재시도_토픽을_거치지_않고_바로_DLT로_간다() {
        Exception brokenJson;
        try {
            JsonMapper.builder().build().readValue("{이건 JSON이 아니다", Object.class);
            throw new AssertionError("예외가 나야 한다");
        } catch (JacksonException e) {
            brokenJson = listenerFailure(e);
        }

        assertThat(next(MAIN, 1, brokenJson)).isEqualTo(DLT);
        assertThat(next(MAIN, 1, listenerFailure(new IllegalArgumentException("잘못된 값")))).isEqualTo(DLT);
    }

    @Test
    void 재시도_간격은_토픽마다_두_배씩_길어진다() {
        Exception failure = listenerFailure(new CannotAcquireLockException("락 경합"));

        assertThat(delayOf(MAIN, 1, failure)).isEqualTo(1_000L);
        assertThat(delayOf(RETRY_1S, 2, failure)).isEqualTo(2_000L);
        assertThat(delayOf(RETRY_2S, 3, failure)).isEqualTo(4_000L);
    }

    @Test
    void 원본_토픽과_재시도_토픽_DLT_각각에_리스너_컨테이너가_만들어진다() {
        List<String> topics = registry.getListenerContainers().stream()
                .flatMap(container -> Arrays.stream(container.getContainerProperties().getTopics()))
                .toList();

        assertThat(topics).contains(MAIN, RETRY_1S, RETRY_2S, RETRY_4S, DLT,
                "inventory-events", "inventory-events.notification-service.DLT");
    }
}
