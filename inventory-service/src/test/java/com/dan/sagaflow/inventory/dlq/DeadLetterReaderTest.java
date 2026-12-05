package com.dan.sagaflow.inventory.dlq;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;

class DeadLetterReaderTest {

    static final String DLT = "order-events.inventory-service.DLT";
    static final TopicPartition TP = new TopicPartition(DLT, 0);

    MockConsumer<String, String> consumer = new MockConsumer<>("earliest");
    DeadLetterReader reader = new DeadLetterReader(() -> consumer, "inventory-service");

    /** DLQ 토픽에 offset 0, 1 두 건이 쌓여 있는 상황을 만든다. 레코드는 파티션이 할당된 뒤 poll 때 들어온다. */
    void givenTwoDeadLetters() {
        consumer.updatePartitions(DLT, List.of(new PartitionInfo(DLT, 0, null, null, null)));
        consumer.updateBeginningOffsets(Map.of(TP, 0L));
        consumer.updateEndOffsets(Map.of(TP, 2L));
        consumer.schedulePollTask(() -> {
            consumer.addRecord(deadLetter(0, "7", "{깨진 JSON", "JacksonException"));
            consumer.addRecord(deadLetter(1, "8", "{\"ok\":true}", "락 경합"));
        });
    }

    ConsumerRecord<String, String> deadLetter(long offset, String key, String value, String exceptionMessage) {
        ConsumerRecord<String, String> record = new ConsumerRecord<>(DLT, 0, offset, key, value);
        record.headers().add("kafka_dlt-original-topic", "order-events".getBytes(StandardCharsets.UTF_8));
        record.headers().add("kafka_dlt-exception-message", exceptionMessage.getBytes(StandardCharsets.UTF_8));
        return record;
    }

    @Test
    void DLQ에_쌓인_메시지를_모두_읽고_실패_사유와_원본_토픽을_헤더에서_꺼낸다() {
        givenTwoDeadLetters();

        List<DeadLetter> result = reader.readAll();

        assertThat(result).containsExactly(
                new DeadLetter(DLT, 0, 0, "7", "{깨진 JSON", "order-events", "JacksonException"),
                new DeadLetter(DLT, 0, 1, "8", "{\"ok\":true}", "order-events", "락 경합"));
    }

    @Test
    void DLQ_토픽이_없거나_비어_있으면_빈_목록이다() {
        assertThat(reader.readAll()).isEmpty();
    }

    @Test
    void 위치를_지정해_메시지_하나를_읽는다() {
        givenTwoDeadLetters();

        assertThat(reader.read(DLT, 0, 1)).contains(
                new DeadLetter(DLT, 0, 1, "8", "{\"ok\":true}", "order-events", "락 경합"));
    }

    @Test
    void 이_서비스의_DLQ가_아닌_토픽은_읽지_않는다() {
        assertThat(reader.read("order-events", 0, 0)).isEmpty();
        assertThat(reader.read("order-events.payment-service.DLT", 0, 0)).isEmpty();
    }
}
