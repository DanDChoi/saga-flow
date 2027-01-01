package com.dan.sagaflow.payment.application;

import com.dan.sagaflow.common.event.EventEnvelope;
import com.dan.sagaflow.common.event.OrderCancelledPayload;
import com.dan.sagaflow.common.event.PaymentCompletedPayload;
import com.dan.sagaflow.common.event.PaymentFailedPayload;
import com.dan.sagaflow.common.event.StockReservedPayload;
import com.dan.sagaflow.common.event.Topics;
import com.dan.sagaflow.payment.domain.Payment;
import com.dan.sagaflow.payment.domain.PaymentRepository;
import com.dan.sagaflow.payment.idempotency.ProcessedEvent;
import com.dan.sagaflow.payment.idempotency.ProcessedEventRepository;
import com.dan.sagaflow.payment.outbox.OutboxWriter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/**
 * 결제 결과 저장과 그 결과 이벤트(outbox 기록)를 한 트랜잭션으로 처리한다.
 * 결제 기록만 남고 이벤트가 사라지거나, 이벤트만 나가고 결제 기록이 없는 일이 없다.
 */
@Service
public class PaymentService {

    private static final Logger log = LoggerFactory.getLogger(PaymentService.class);

    private final PaymentRepository paymentRepository;
    private final PaymentGateway paymentGateway;
    private final OutboxWriter outboxWriter;
    private final ProcessedEventRepository processedEventRepository;

    public PaymentService(PaymentRepository paymentRepository, PaymentGateway paymentGateway,
                          OutboxWriter outboxWriter, ProcessedEventRepository processedEventRepository) {
        this.paymentRepository = paymentRepository;
        this.paymentGateway = paymentGateway;
        this.outboxWriter = outboxWriter;
        this.processedEventRepository = processedEventRepository;
    }

    /**
     * 결제를 시도하고 결과(성공/실패)를 Payment로 저장하면서 PAYMENT_COMPLETED 또는 PAYMENT_FAILED를 기록한다.
     * 거절은 예외가 아니라 FAILED 결과다. (예외를 올리면 롤백되어 실패 이벤트도 사라진다)
     * PAYMENT_FAILED에는 재고 복구에 필요한 productId, quantity를 STOCK_RESERVED에서 받아 그대로 싣는다.
     *
     * <p>멱등: 이미 처리한 eventId(= 중복 전달된 메시지)면 결제하지 않고 null을 돌려준다.
     * 같은 주문을 두 번 결제하면 안 되기 때문이다.
     */
    @Transactional
    public Payment pay(String eventId, StockReservedPayload reserved) {
        if (alreadyProcessed(eventId, StockReservedPayload.EVENT_TYPE)) {
            return null;
        }
        Long orderId = reserved.orderId();
        PaymentGateway.PaymentResult result = paymentGateway.charge(orderId, reserved.totalAmount());

        if (result.success()) {
            Payment payment = paymentRepository.save(Payment.completed(orderId, reserved.totalAmount()));
            outboxWriter.append(Topics.PAYMENT_EVENTS, EventEnvelope.of(PaymentCompletedPayload.EVENT_TYPE,
                    String.valueOf(orderId),
                    new PaymentCompletedPayload(orderId, payment.getId(), payment.getAmount())));
            return payment;
        }

        log.warn("결제 실패 orderId={} reason={}", orderId, result.failureReason());
        Payment payment = paymentRepository.save(Payment.failed(orderId, reserved.totalAmount(), result.failureReason()));
        outboxWriter.append(Topics.PAYMENT_EVENTS, EventEnvelope.of(PaymentFailedPayload.EVENT_TYPE,
                String.valueOf(orderId),
                new PaymentFailedPayload(orderId, reserved.productId(), reserved.quantity(), result.failureReason())));
        return payment;
    }

    /**
     * 주문이 취소되었을 때의 처리. 결제 기록이 없으면 CANCELLED 표시를 남긴다. (Day 64)
     * 표시를 보고 결제를 건너뛰는 것은 Day 65, 이미 성공한 결제의 환불은 Day 68에서 붙인다.
     *
     * <p>멱등: 이미 처리한 eventId면 아무것도 하지 않는다.
     */
    @Transactional
    public void cancel(String eventId, OrderCancelledPayload cancelled) {
        if (alreadyProcessed(eventId, OrderCancelledPayload.EVENT_TYPE)) {
            return;
        }
        Long orderId = cancelled.orderId();
        if (paymentRepository.existsByOrderId(orderId)) {
            log.info("결제 기록이 있는 주문의 취소 수신 orderId={} reason={}", orderId, cancelled.reason());
            return;
        }
        paymentRepository.save(Payment.cancelled(orderId));
        log.info("결제 전에 취소된 주문으로 표시 orderId={} reason={}", orderId, cancelled.reason());
    }

    /**
     * 이 eventId를 처리했다고 기록하고, 이미 기록돼 있었으면 true를 돌려준다.
     *
     * <p>기록은 호출자의 트랜잭션에 참여하므로 결제 기록과 함께 커밋/롤백된다.
     * 거의 동시에 같은 이벤트가 들어오면 PK 제약 때문에 한쪽 insert는 실패하고 그 트랜잭션은 통째로 롤백된다.
     * 이 검사는 외부 호출(게이트웨이)보다 먼저 해야 중복 이벤트가 실제 결제를 일으키지 않는다.
     */
    private boolean alreadyProcessed(String eventId, String eventType) {
        if (processedEventRepository.existsById(eventId)) {
            log.info("이미 처리한 이벤트라 건너뜀 eventId={}", eventId);
            return true;
        }
        processedEventRepository.saveAndFlush(new ProcessedEvent(eventId, eventType));
        return false;
    }
}
