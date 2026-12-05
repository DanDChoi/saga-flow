package com.dan.sagaflow.inventory.dlq;

/**
 * DLQ 토픽에 쌓인 메시지 하나. 실패 사유와 원본 위치는 DeadLetterPublishingRecoverer가 헤더에 담아 둔 값이다.
 *
 * @param dlqTopic        이 메시지가 들어 있는 DLQ 토픽
 * @param partition       DLQ 토픽에서의 파티션
 * @param offset          DLQ 토픽에서의 offset (재처리 대상을 가리키는 주소)
 * @param key             원본 메시지 key
 * @param value           원본 메시지 value (실패했던 그대로의 JSON)
 * @param originalTopic   원래 구독하던 토픽
 * @param exceptionMessage 실패 사유
 */
public record DeadLetter(
        String dlqTopic,
        int partition,
        long offset,
        String key,
        String value,
        String originalTopic,
        String exceptionMessage
) {
}
