package com.dan.sagaflow.notification.config;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.util.backoff.BackOffExecution;
import org.springframework.kafka.support.ExponentialBackOffWithMaxRetries;

@SpringBootTest
@ActiveProfiles("test")
class KafkaConsumerConfigTest {

    @Autowired
    ExponentialBackOffWithMaxRetries backOff;

    @Autowired
    ConcurrentKafkaListenerContainerFactory<?, ?> listenerContainerFactory;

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
}
