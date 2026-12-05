package com.dan.sagaflow.inventory.dlq;

import com.dan.sagaflow.common.event.Topics;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Supplier;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Header;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/**
 * 이 서비스의 DLQ 토픽(원본토픽.컨슈머그룹.DLT)에서 메시지를 읽는다.
 *
 * <p>컨슈머 그룹에 속하지 않는 일회용 컨슈머로 파티션을 직접 지정(assign)해 읽는다. offset을 커밋하지 않으므로
 * 조회해도 DLQ의 상태는 변하지 않고, 몇 번을 읽어도 같은 메시지가 보인다.
 */
@Component
public class DeadLetterReader {

    private static final int MAX_EMPTY_POLLS = 3;
    private static final Duration POLL_TIMEOUT = Duration.ofMillis(500);

    private final Supplier<Consumer<String, String>> consumerSupplier;
    private final List<String> dlqTopics;

    public DeadLetterReader(Supplier<Consumer<String, String>> dlqConsumerSupplier,
                            @Value("${spring.kafka.consumer.group-id}") String groupId) {
        this.consumerSupplier = dlqConsumerSupplier;
        // 이 서비스가 구독하는 토픽마다 DLQ 토픽이 하나씩 있다.
        this.dlqTopics = List.of(Topics.ORDER_EVENTS + "." + groupId + ".DLT",
                Topics.PAYMENT_EVENTS + "." + groupId + ".DLT");
    }

    /** DLQ 토픽 전체의 메시지를 처음부터 끝까지 읽는다. */
    public List<DeadLetter> readAll() {
        try (Consumer<String, String> consumer = consumerSupplier.get()) {
            List<TopicPartition> partitions = partitionsOf(consumer);
            if (partitions.isEmpty()) {
                return List.of();
            }
            consumer.assign(partitions);
            consumer.seekToBeginning(partitions);
            Map<TopicPartition, Long> endOffsets = consumer.endOffsets(partitions);

            List<DeadLetter> result = new ArrayList<>();
            int emptyPolls = 0;
            while (!reachedEnd(consumer, partitions, endOffsets) && emptyPolls < MAX_EMPTY_POLLS) {
                var records = consumer.poll(POLL_TIMEOUT);
                emptyPolls = records.isEmpty() ? emptyPolls + 1 : 0;
                records.forEach(record -> result.add(toDeadLetter(record)));
            }
            return result;
        }
    }

    /** DLQ 토픽의 특정 위치 메시지 하나를 읽는다. 없으면 empty. */
    public Optional<DeadLetter> read(String dlqTopic, int partition, long offset) {
        if (!dlqTopics.contains(dlqTopic)) {
            return Optional.empty(); // 이 서비스의 DLQ가 아닌 토픽은 읽지 않는다.
        }
        TopicPartition topicPartition = new TopicPartition(dlqTopic, partition);
        try (Consumer<String, String> consumer = consumerSupplier.get()) {
            consumer.assign(List.of(topicPartition));
            consumer.seek(topicPartition, offset);
            int emptyPolls = 0;
            while (emptyPolls < MAX_EMPTY_POLLS) {
                var records = consumer.poll(POLL_TIMEOUT);
                emptyPolls = records.isEmpty() ? emptyPolls + 1 : 0;
                for (ConsumerRecord<String, String> record : records.records(topicPartition)) {
                    if (record.offset() == offset) {
                        return Optional.of(toDeadLetter(record));
                    }
                }
            }
            return Optional.empty();
        }
    }

    private List<TopicPartition> partitionsOf(Consumer<String, String> consumer) {
        List<TopicPartition> partitions = new ArrayList<>();
        for (String topic : dlqTopics) {
            var infos = consumer.partitionsFor(topic);
            if (infos != null) {
                infos.forEach(info -> partitions.add(new TopicPartition(info.topic(), info.partition())));
            }
        }
        return partitions;
    }

    private boolean reachedEnd(Consumer<String, String> consumer, List<TopicPartition> partitions,
                               Map<TopicPartition, Long> endOffsets) {
        return partitions.stream().allMatch(tp -> consumer.position(tp) >= endOffsets.getOrDefault(tp, 0L));
    }

    private DeadLetter toDeadLetter(ConsumerRecord<String, String> record) {
        return new DeadLetter(record.topic(), record.partition(), record.offset(), record.key(), record.value(),
                headerValue(record, "kafka_dlt-original-topic"), headerValue(record, "kafka_dlt-exception-message"));
    }

    private String headerValue(ConsumerRecord<?, ?> record, String name) {
        Header header = record.headers().lastHeader(name);
        return header == null ? null : new String(header.value(), StandardCharsets.UTF_8);
    }
}
