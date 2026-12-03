package com.dan.sagaflow.notification.config;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.dao.CannotAcquireLockException;
import org.springframework.dao.TransientDataAccessResourceException;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.listener.ListenerExecutionFailedException;
import org.springframework.kafka.support.ExceptionMatcher;
import org.springframework.kafka.support.ExponentialBackOffWithMaxRetries;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.util.backoff.BackOffExecution;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.json.JsonMapper;

@SpringBootTest
@ActiveProfiles("test")
class KafkaConsumerConfigTest {

    @Autowired
    ExponentialBackOffWithMaxRetries backOff;

    @Autowired
    ConcurrentKafkaListenerContainerFactory<?, ?> listenerContainerFactory;

    @Autowired
    DefaultErrorHandler errorHandler;

    @Test
    void 재시도는_세_번이고_간격은_두_배씩_늘어난_뒤_포기한다() {
        BackOffExecution execution = backOff.start();

        assertThat(execution.nextBackOff()).isEqualTo(500);
        assertThat(execution.nextBackOff()).isEqualTo(1_000);
        assertThat(execution.nextBackOff()).isEqualTo(2_000);
        assertThat(execution.nextBackOff()).isEqualTo(BackOffExecution.STOP);
    }

    @Test
    void 리스너_컨테이너에_재시도_에러_핸들러가_붙어_있다() {
        var container = listenerContainerFactory.createContainer("any-topic");

        assertThat(container.getCommonErrorHandler()).isInstanceOf(DefaultErrorHandler.class);
    }

    @Test
    void 형식이_깨진_메시지와_잘못된_값은_재시도하지_않고_일시적_장애는_재시도한다() {
        ExceptionMatcher matcher = ReflectionTestUtils.invokeMethod(errorHandler, "getExceptionMatcher");

        // 재시도해도 소용없는 영구적 실패
        assertThat(matcher.match(brokenJson())).isFalse();
        assertThat(matcher.match(new IllegalArgumentException("수량이 0 이하"))).isFalse();
        // 일시적 장애는 재시도 대상
        assertThat(matcher.match(new CannotAcquireLockException("락 경합"))).isTrue();
        assertThat(matcher.match(new TransientDataAccessResourceException("DB 연결 순간 끊김"))).isTrue();
        assertThat(matcher.match(new IllegalStateException("그 밖의 예외는 기본적으로 재시도"))).isTrue();
    }

    @Test
    void 리스너가_감싼_예외도_원인을_따라가_분류한다() {
        ExceptionMatcher matcher = ReflectionTestUtils.invokeMethod(errorHandler, "getExceptionMatcher");

        // 리스너에서 던진 예외는 ListenerExecutionFailedException으로 감싸져 에러 핸들러에 도착한다.
        assertThat(matcher.match(new ListenerExecutionFailedException("리스너 실패", brokenJson()))).isFalse();
        assertThat(matcher.match(new ListenerExecutionFailedException("리스너 실패", new CannotAcquireLockException("락 경합"))))
                .isTrue();
    }

    private static Exception brokenJson() {
        try {
            JsonMapper.builder().build().readValue("{이건 JSON이 아니다", Object.class);
            throw new AssertionError("예외가 나야 한다");
        } catch (JacksonException e) {
            return e;
        }
    }
}
