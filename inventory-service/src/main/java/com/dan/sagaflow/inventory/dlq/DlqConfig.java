package com.dan.sagaflow.inventory.dlq;

import java.util.function.Supplier;
import org.apache.kafka.clients.consumer.Consumer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.ConsumerFactory;

@Configuration
public class DlqConfig {

    /**
     * DLQ를 읽을 때마다 새 컨슈머를 만든다. 서비스의 리스너 컨슈머와 그룹을 분리해서(-dlq-admin)
     * 조회가 실제 처리 중인 컨슈머의 파티션 할당이나 offset에 영향을 주지 않게 한다.
     */
    @Bean
    public Supplier<Consumer<String, String>> dlqConsumerSupplier(ConsumerFactory<String, String> consumerFactory) {
        return () -> consumerFactory.createConsumer("inventory-service-dlq-admin", "dlq-admin");
    }
}
