package com.dan.sagaflow.inventory;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.Map;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.springframework.kafka.core.ProducerFactory;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.test.context.ActiveProfiles;

/** 메시지 유실/중복과 직결되는 Kafka 클라이언트 설정이 의도대로 적용됐는지 확인한다. */
@SpringBootTest
@ActiveProfiles("test")
class KafkaConfigTest {

    @Autowired
    ConsumerFactory<?, ?> consumerFactory;

    @Autowired
    ConcurrentKafkaListenerContainerFactory<?, ?> listenerContainerFactory;

    @Autowired
    ProducerFactory<?, ?> producerFactory;

    @Test
    void 프로듀서는_acks_all과_멱등성이_켜져_있다() {
        Map<String, Object> config = producerFactory.getConfigurationProperties();

        assertThat(config.get(ProducerConfig.ACKS_CONFIG)).hasToString("all");
        assertThat(config.get(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG)).hasToString("true");
        assertThat(config.get(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION)).hasToString("5");
    }

    @Test
    void 컨슈머는_자동_커밋을_끄고_레코드_처리가_끝난_뒤에_커밋한다() {
        Map<String, Object> config = consumerFactory.getConfigurationProperties();

        assertThat(config.get(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG)).hasToString("false");
        assertThat(listenerContainerFactory.getContainerProperties().getAckMode())
                .isEqualTo(ContainerProperties.AckMode.RECORD);
    }
}
