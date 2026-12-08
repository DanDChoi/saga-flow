package com.dan.sagaflow.payment.config;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.kafka.clients.consumer.ConsumerPartitionAssignor.Subscription;
import org.apache.kafka.clients.consumer.RangeAssignor;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;

/**
 * 컨슈머 그룹 스케일아웃 실험 (Day 42). 브로커 없이 Kafka의 파티션 할당기(RangeAssignor)만 돌려 본다.
 *
 * <p>같은 group-id의 인스턴스를 늘리면 파티션이 나뉘어 병렬 처리되지만, 파티션 수(3)보다 많아지면
 * 남는 인스턴스는 아무 파티션도 받지 못하고 논다. 즉 병렬도의 상한은 파티션 수다.
 */
class ConsumerGroupScaleOutTest {

    private static final String TOPIC = "inventory-events";
    private static final int PARTITIONS = 3;

    private static Map<String, List<TopicPartition>> assign(int consumers) {
        Map<String, Subscription> subscriptions = new HashMap<>();
        for (int i = 1; i <= consumers; i++) {
            subscriptions.put("consumer-" + i, new Subscription(List.of(TOPIC)));
        }
        return new RangeAssignor().assign(Map.of(TOPIC, PARTITIONS), subscriptions).entrySet().stream()
                .collect(java.util.stream.Collectors.toMap(Map.Entry::getKey, e -> e.getValue()));
    }

    @Test
    void 인스턴스가_하나면_파티션_3개를_모두_받는다() {
        assertThat(assign(1).get("consumer-1")).hasSize(3);
    }

    @Test
    void 인스턴스가_셋이면_파티션을_하나씩_나눠_받는다() {
        Map<String, List<TopicPartition>> assigned = assign(3);
        assertThat(assigned.values()).allSatisfy(partitions -> assertThat(partitions).hasSize(1));
    }

    @Test
    void 인스턴스가_파티션보다_많으면_남는_인스턴스는_논다() {
        Map<String, List<TopicPartition>> assigned = assign(4);
        long idle = assigned.values().stream().filter(List::isEmpty).count();
        assertThat(idle).isEqualTo(1);
    }
}
