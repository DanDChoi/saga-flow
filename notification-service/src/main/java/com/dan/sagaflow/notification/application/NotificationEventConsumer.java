package com.dan.sagaflow.notification.application;

import com.dan.sagaflow.common.event.EventEnvelope;
import com.dan.sagaflow.common.event.PaymentCompletedPayload;
import com.dan.sagaflow.common.event.PaymentFailedPayload;
import com.dan.sagaflow.common.event.StockFailedPayload;
import com.dan.sagaflow.common.event.Topics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.BackOff;
import org.springframework.kafka.annotation.DltHandler;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.RetryableTopic;
import org.springframework.kafka.retrytopic.DltStrategy;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;
import tools.jackson.core.JacksonException;
import tools.jackson.core.type.TypeReference;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/**
 * 사용자에게 결과를 알려야 하는 이벤트(결제 완료/실패, 재고 부족)만 골라 알림으로 기록한다.
 * 이 서비스는 이벤트를 소비만 하고 아무 이벤트도 발행하지 않는다. (Saga의 말단)
 */
@Component
public class NotificationEventConsumer {

    private static final Logger log = LoggerFactory.getLogger(NotificationEventConsumer.class);

    private final JsonMapper jsonMapper;
    private final NotificationService notificationService;

    public NotificationEventConsumer(JsonMapper jsonMapper, NotificationService notificationService) {
        this.jsonMapper = jsonMapper;
        this.notificationService = notificationService;
    }

    /**
     * 비차단 재시도(@RetryableTopic) 적용. 처리에 실패하면 이 메시지를 재시도 토픽으로 옮기고 원래 파티션은
     * 바로 다음 메시지로 진행한다. 지정한 시간만큼 지난 뒤 재시도 토픽에서 다시 처리하고, 모두 실패하면 DLT로 보낸다.
     *
     * <p>다른 서비스는 Day 36의 블로킹 재시도(같은 파티션을 막고 그 자리에서 재시도)를 쓴다. 알림은 순서가 중요하지 않고
     * 실패 하나 때문에 뒤의 알림까지 늦으면 안 되므로 비차단 방식이 어울린다.
     *
     * <p>토픽 이름에 서비스 이름을 넣어(예: inventory-events-notification-service-retry-0) 같은 원본 토픽을 쓰는
     * 다른 서비스와 이름이 겹치지 않게 한다. 예외를 던진 리스너는 ListenerExecutionFailedException으로 감싸지므로
     * traversingCauses로 원인 예외를 따라가 분류한다.
     */
    @RetryableTopic(
            attempts = "4",
            backOff = @BackOff(delay = 1_000, multiplier = 2.0, maxDelay = 10_000),
            exclude = {JacksonException.class, IllegalArgumentException.class},
            traversingCauses = "true",
            retryTopicSuffix = "-notification-service-retry",
            dltTopicSuffix = ".notification-service.DLT",
            dltStrategy = DltStrategy.FAIL_ON_ERROR)
    @KafkaListener(id = "notification-events", idIsGroup = false,
            topics = {Topics.INVENTORY_EVENTS, Topics.PAYMENT_EVENTS})
    public void onEvent(String message) {
        EventEnvelope<JsonNode> event =
                jsonMapper.readValue(message, new TypeReference<EventEnvelope<JsonNode>>() {});

        switch (event.eventType()) {
            case PaymentCompletedPayload.EVENT_TYPE -> {
                PaymentCompletedPayload p = jsonMapper.treeToValue(event.payload(), PaymentCompletedPayload.class);
                notificationService.record(p.orderId(), event.eventType(),
                        "주문 %d의 결제가 완료되었습니다. (%d원)".formatted(p.orderId(), p.amount()));
            }
            case PaymentFailedPayload.EVENT_TYPE -> {
                PaymentFailedPayload p = jsonMapper.treeToValue(event.payload(), PaymentFailedPayload.class);
                notificationService.record(p.orderId(), event.eventType(),
                        "주문 %d의 결제에 실패했습니다. 사유: %s".formatted(p.orderId(), p.reason()));
            }
            case StockFailedPayload.EVENT_TYPE -> {
                StockFailedPayload p = jsonMapper.treeToValue(event.payload(), StockFailedPayload.class);
                notificationService.record(p.orderId(), event.eventType(),
                        "주문 %d의 재고를 확보하지 못했습니다. 사유: %s".formatted(p.orderId(), p.reason()));
            }
            default -> log.debug("알림 대상이 아닌 이벤트 무시 type={}", event.eventType());
        }
    }

    /** 재시도를 모두 소진했거나 재시도 불가로 분류된 메시지가 DLT에 도착하면 호출된다. 지금은 기록만 남긴다. */
    @DltHandler
    public void onDeadLetter(String message, @Header(KafkaHeaders.RECEIVED_TOPIC) String topic) {
        log.error("알림 처리 최종 실패 dlt={} message={}", topic, message);
    }
}
