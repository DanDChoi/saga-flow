package com.dan.sagaflow.payment.application;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.dan.sagaflow.common.event.StockReservedPayload;
import com.dan.sagaflow.payment.domain.PaymentRepository;
import com.dan.sagaflow.payment.idempotency.ProcessedEventRepository;
import com.dan.sagaflow.payment.outbox.OutboxEvent;
import com.dan.sagaflow.payment.outbox.OutboxEventRepository;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.transaction.support.TransactionTemplate;

/** 멱등 결제. 같은 STOCK_RESERVED가 여러 번 와도 같은 주문을 두 번 결제하지 않는다. 테스트마다 다른 주문/이벤트 ID를 쓴다. */
@SpringBootTest
@ActiveProfiles("test")
class IdempotentPaymentTest {

    static String reservedMessage(String eventId, long orderId, long totalAmount) {
        return """
                {"eventId":"%s","eventType":"STOCK_RESERVED","aggregateId":"%d",
                 "occurredAt":"2026-11-29T00:00:00Z",
                 "payload":{"orderId":%d,"productId":100,"quantity":3,"totalAmount":%d}}
                """.formatted(eventId, orderId, orderId, totalAmount);
    }

    @Autowired
    StockEventConsumer consumer;

    @Autowired
    PaymentService paymentService;

    @Autowired
    PaymentRepository paymentRepository;

    @Autowired
    OutboxEventRepository outboxEventRepository;

    @Autowired
    ProcessedEventRepository processedEventRepository;

    @Autowired
    TransactionTemplate transactionTemplate;

    long paymentCount(long orderId) {
        return paymentRepository.findAll().stream().filter(p -> p.getOrderId().equals(orderId)).count();
    }

    List<OutboxEvent> outboxOf(long orderId) {
        return outboxEventRepository.findAll().stream()
                .filter(e -> e.getAggregateId().equals(String.valueOf(orderId))).toList();
    }

    @Test
    void 같은_이벤트가_두_번_도착해도_결제는_한_번만_일어난다() {
        consumer.onInventoryEvent(reservedMessage("pay-dup-1", 601L, 15_000L));
        consumer.onInventoryEvent(reservedMessage("pay-dup-1", 601L, 15_000L)); // 같은 메시지 재전달

        assertThat(paymentCount(601L)).isEqualTo(1);
        assertThat(outboxOf(601L)).extracting(OutboxEvent::getEventType).containsExactly("PAYMENT_COMPLETED");
    }

    @Test
    void 결제가_거절된_이벤트가_다시_와도_실패_이벤트는_한_번만_기록된다() {
        consumer.onInventoryEvent(reservedMessage("pay-dup-2", 602L, 5_000_000L));
        consumer.onInventoryEvent(reservedMessage("pay-dup-2", 602L, 5_000_000L));

        assertThat(paymentCount(602L)).isEqualTo(1);
        assertThat(outboxOf(602L)).extracting(OutboxEvent::getEventType).containsExactly("PAYMENT_FAILED");
    }

    @Test
    void 처리_중_롤백되면_처리_기록도_사라져서_재전달_때_다시_결제된다() {
        StockReservedPayload payload = new StockReservedPayload(603L, 100L, 3, 15_000L);

        assertThatThrownBy(() -> transactionTemplate.executeWithoutResult(status -> {
            paymentService.pay("pay-dup-3", payload);
            throw new IllegalStateException("커밋 직전 장애");
        })).isInstanceOf(IllegalStateException.class);
        assertThat(paymentCount(603L)).isZero();
        assertThat(processedEventRepository.existsById("pay-dup-3")).isFalse();

        paymentService.pay("pay-dup-3", payload);
        assertThat(paymentCount(603L)).isEqualTo(1);
    }

    @Test
    void 같은_이벤트가_동시에_두_번_들어와도_결제는_한_번만_일어난다() throws Exception {
        CountDownLatch start = new CountDownLatch(1);
        StockReservedPayload payload = new StockReservedPayload(604L, 100L, 3, 15_000L);

        ExecutorService executor = Executors.newFixedThreadPool(2);
        List<Future<?>> futures = new ArrayList<>();
        try {
            for (int i = 0; i < 2; i++) {
                futures.add(executor.submit(() -> {
                    start.await();
                    paymentService.pay("pay-dup-4", payload);
                    return null;
                }));
            }
            start.countDown();
            // 늦게 들어온 쪽은 건너뛰거나 PK 위반으로 롤백된다. 어느 쪽이든 결제는 한 번뿐이어야 한다.
            for (Future<?> future : futures) {
                try {
                    future.get(30, TimeUnit.SECONDS);
                } catch (ExecutionException ignored) {
                    // PK 위반으로 실패한 쪽. 메시지는 재전달되어 다음에 건너뛰게 된다.
                }
            }
        } finally {
            executor.shutdownNow();
        }

        assertThat(paymentCount(604L)).isEqualTo(1);
        assertThat(outboxOf(604L)).hasSize(1);
    }
}
