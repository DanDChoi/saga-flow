package com.dan.sagaflow.order.outbox;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.charset.StandardCharsets;
import java.util.HashSet;
import java.util.Set;
import org.apache.kafka.clients.producer.internals.BuiltInPartitioner;
import org.junit.jupiter.api.Test;

/**
 * 파티션 키(orderId)와 순서 보장 (Day 41).
 *
 * <p>Kafka 프로듀서는 키가 있으면 murmur2 해시로 파티션을 고른다. 같은 키는 항상 같은 파티션이므로
 * 한 주문의 이벤트(OrderCreated -> ...)는 한 파티션 안에서 발행 순서대로 소비된다.
 * 순서는 파티션 안에서만 보장되므로, 다른 주문끼리의 순서는 보장되지 않는다.
 */
class PartitionKeyTest {

    private static final int PARTITIONS = 3;

    private static int partitionOf(String key) {
        return BuiltInPartitioner.partitionForKey(key.getBytes(StandardCharsets.UTF_8), PARTITIONS);
    }

    @Test
    void 같은_주문ID는_항상_같은_파티션이다() {
        for (long orderId = 1; orderId <= 100; orderId++) {
            String key = String.valueOf(orderId);
            int first = partitionOf(key);
            for (int i = 0; i < 5; i++) {
                assertThat(partitionOf(key)).isEqualTo(first);
            }
        }
    }

    @Test
    void 다른_주문ID들은_여러_파티션으로_흩어진다() {
        Set<Integer> used = new HashSet<>();
        for (long orderId = 1; orderId <= 100; orderId++) {
            used.add(partitionOf(String.valueOf(orderId)));
        }
        assertThat(used).hasSize(PARTITIONS);
    }
}
