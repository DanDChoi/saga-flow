package com.dan.sagaflow.inventory.dlq;

import com.dan.sagaflow.common.event.Topics;
import com.dan.sagaflow.inventory.application.OrderEventConsumer;
import com.dan.sagaflow.inventory.application.PaymentEventConsumer;
import java.util.Optional;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

/**
 * DLQ 메시지를 다시 처리한다.
 *
 * <p>원래 토픽에 다시 발행하지 않고 이 서비스의 핸들러를 직접 호출한다. 원래 토픽에 다시 넣으면 같은 토픽을 구독하는
 * 다른 서비스들도 그 메시지를 또 받기 때문이다. 이 서비스가 이미 처리한 이벤트라면 멱등 처리(processed_event)가
 * 건너뛰므로 같은 메시지를 여러 번 재처리해도 안전하다.
 */
@Service
public class DlqReplayService {

    private static final Logger log = LoggerFactory.getLogger(DlqReplayService.class);

    private final DeadLetterReader reader;
    private final OrderEventConsumer orderEventConsumer;
    private final PaymentEventConsumer paymentEventConsumer;

    public DlqReplayService(DeadLetterReader reader, OrderEventConsumer orderEventConsumer,
                            PaymentEventConsumer paymentEventConsumer) {
        this.reader = reader;
        this.orderEventConsumer = orderEventConsumer;
        this.paymentEventConsumer = paymentEventConsumer;
    }

    /**
     * 재처리한다. 해당 위치에 메시지가 없으면 empty. 처리가 다시 실패하면 예외가 그대로 올라간다.
     */
    public Optional<DeadLetter> replay(String dlqTopic, int partition, long offset) {
        Optional<DeadLetter> found = reader.read(dlqTopic, partition, offset);
        found.ifPresent(deadLetter -> {
            log.info("DLQ 메시지 재처리 topic={} partition={} offset={} originalTopic={}",
                    dlqTopic, partition, offset, deadLetter.originalTopic());
            switch (deadLetter.originalTopic() == null ? "" : deadLetter.originalTopic()) {
                case Topics.ORDER_EVENTS -> orderEventConsumer.onOrderEvent(deadLetter.value());
                case Topics.PAYMENT_EVENTS -> paymentEventConsumer.onPaymentEvent(deadLetter.value());
                default -> throw new IllegalStateException("재처리할 수 없는 원본 토픽: " + deadLetter.originalTopic());
            }
        });
        return found;
    }
}
