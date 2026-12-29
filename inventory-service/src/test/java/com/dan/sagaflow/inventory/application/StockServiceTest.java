package com.dan.sagaflow.inventory.application;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.dan.sagaflow.common.event.OrderCancelledPayload;
import com.dan.sagaflow.common.event.OrderCreatedPayload;
import com.dan.sagaflow.common.event.PaymentFailedPayload;
import com.dan.sagaflow.common.event.Topics;
import com.dan.sagaflow.inventory.domain.ReservationStatus;
import com.dan.sagaflow.inventory.domain.Stock;
import com.dan.sagaflow.inventory.domain.StockRepository;
import com.dan.sagaflow.inventory.domain.StockReservation;
import com.dan.sagaflow.inventory.domain.StockReservationRepository;
import com.dan.sagaflow.inventory.outbox.OutboxEvent;
import com.dan.sagaflow.inventory.outbox.OutboxEventRepository;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.transaction.support.TransactionTemplate;

/** 테스트끼리 간섭하지 않도록 테스트마다 다른 상품 ID와 주문 ID를 쓴다. (outbox는 주문 ID로 걸러 본다) */
@SpringBootTest
@ActiveProfiles("test")
class StockServiceTest {

    @Autowired
    StockService stockService;

    @Autowired
    StockRepository stockRepository;

    @Autowired
    OutboxEventRepository outboxEventRepository;

    @Autowired
    StockReservationRepository reservationRepository;

    @Autowired
    TransactionTemplate transactionTemplate;

    List<OutboxEvent> outboxOf(long orderId) {
        return outboxEventRepository.findAll().stream()
                .filter(e -> e.getAggregateId().equals(String.valueOf(orderId))).toList();
    }

    @Test
    void 재고를_확보하면_재고가_줄고_STOCK_RESERVED가_미발행으로_outbox에_쌓인다() {
        stockRepository.save(new Stock(1L, 10));

        stockService.reserve("e-101", new OrderCreatedPayload(101L, 1L, 1L, 4, 20_000L));

        assertThat(stockRepository.findById(1L).orElseThrow().getQuantity()).isEqualTo(6);
        List<OutboxEvent> events = outboxOf(101L);
        assertThat(events).hasSize(1);
        assertThat(events.get(0).getEventType()).isEqualTo("STOCK_RESERVED");
        assertThat(events.get(0).getTopic()).isEqualTo(Topics.INVENTORY_EVENTS);
        assertThat(events.get(0).isPublished()).isFalse();
        assertThat(events.get(0).getPayload()).contains("\"totalAmount\":20000");

        StockReservation reservation = reservationRepository.findById(101L).orElseThrow();
        assertThat(reservation.getProductId()).isEqualTo(1L);
        assertThat(reservation.getQuantity()).isEqualTo(4);
        assertThat(reservation.getStatus()).isEqualTo(ReservationStatus.RESERVED);
    }

    @Test
    void 재고가_부족하면_재고는_그대로고_STOCK_FAILED가_outbox에_쌓인다() {
        stockRepository.save(new Stock(2L, 1));

        stockService.reserve("e-102", new OrderCreatedPayload(102L, 1L, 2L, 2, 10_000L));

        assertThat(stockRepository.findById(2L).orElseThrow().getQuantity()).isEqualTo(1);
        List<OutboxEvent> events = outboxOf(102L);
        assertThat(events).extracting(OutboxEvent::getEventType).containsExactly("STOCK_FAILED");
        assertThat(events.get(0).getPayload()).contains("재고 부족");
        assertThat(reservationRepository.existsById(102L)).isFalse();
    }

    @Test
    void 재고_행이_없는_상품도_STOCK_FAILED로_처리한다() {
        stockService.reserve("e-103", new OrderCreatedPayload(103L, 1L, 999L, 1, 1_000L));

        assertThat(outboxOf(103L)).extracting(OutboxEvent::getEventType).containsExactly("STOCK_FAILED");
    }

    @Test
    void 트랜잭션이_롤백되면_재고_변경도_이벤트도_함께_사라진다() {
        stockRepository.save(new Stock(3L, 10));

        assertThatThrownBy(() -> transactionTemplate.executeWithoutResult(status -> {
            stockService.reserve("e-104", new OrderCreatedPayload(104L, 1L, 3L, 4, 20_000L));
            throw new IllegalStateException("커밋 직전 장애");
        })).isInstanceOf(IllegalStateException.class);

        assertThat(stockRepository.findById(3L).orElseThrow().getQuantity()).isEqualTo(10);
        assertThat(outboxOf(104L)).isEmpty();
        assertThat(reservationRepository.existsById(104L)).isFalse();
    }

    @Test
    void 차감했던_재고를_되돌리면_재고가_복구되고_STOCK_RELEASED가_outbox에_쌓인다() {
        stockRepository.save(new Stock(4L, 10));
        stockService.reserve("e-105", new OrderCreatedPayload(105L, 1L, 4L, 4, 20_000L));

        stockService.release("r-105", new PaymentFailedPayload(105L, 4L, 4, "결제 한도 초과"));

        assertThat(stockRepository.findById(4L).orElseThrow().getQuantity()).isEqualTo(10);
        assertThat(outboxOf(105L)).extracting(OutboxEvent::getEventType)
                .containsExactlyInAnyOrder("STOCK_RESERVED", "STOCK_RELEASED");
        assertThat(reservationRepository.findById(105L).orElseThrow().getStatus())
                .isEqualTo(ReservationStatus.RELEASED);
    }

    @Test
    void 재고_행이_없는_상품은_복구할_수_없고_이벤트도_남기지_않는다() {
        reservationRepository.save(new StockReservation(106L, 998L, 1));

        assertThatThrownBy(() -> stockService.release("r-106", new PaymentFailedPayload(106L, 998L, 1, "결제 실패")))
                .isInstanceOf(IllegalStateException.class);

        assertThat(outboxOf(106L)).isEmpty();
    }

    @Test
    void 예약_기록이_없는_주문은_재고를_복구하지_않고_이벤트도_내지_않는다() {
        stockRepository.save(new Stock(5L, 10));

        stockService.release("r-107", new PaymentFailedPayload(107L, 5L, 4, "결제 실패"));

        assertThat(stockRepository.findById(5L).orElseThrow().getQuantity()).isEqualTo(10);
        assertThat(outboxOf(107L)).isEmpty();
    }

    @Test
    void 이미_해제한_예약은_다른_eventId로_또_요청해도_두_번_복구하지_않는다() {
        stockRepository.save(new Stock(6L, 10));
        stockService.reserve("e-108", new OrderCreatedPayload(108L, 1L, 6L, 4, 20_000L));
        stockService.release("r-108-a", new PaymentFailedPayload(108L, 6L, 4, "결제 실패"));

        stockService.release("r-108-b", new PaymentFailedPayload(108L, 6L, 4, "결제 실패"));

        assertThat(stockRepository.findById(6L).orElseThrow().getQuantity()).isEqualTo(10);
        assertThat(outboxOf(108L)).extracting(OutboxEvent::getEventType)
                .containsExactlyInAnyOrder("STOCK_RESERVED", "STOCK_RELEASED");
    }

    @Test
    void 해제가_커밋되기_전에_온_다른_해제는_기다렸다가_건너뛴다() throws Exception {
        stockRepository.save(new Stock(7L, 10));
        stockService.reserve("e-109", new OrderCreatedPayload(109L, 1L, 7L, 4, 20_000L));
        CountDownLatch released = new CountDownLatch(1);
        CountDownLatch commit = new CountDownLatch(1);

        // 첫 번째 해제는 커밋하지 않은 채 예약 행의 잠금을 쥐고 있다.
        CompletableFuture<Void> first = CompletableFuture.runAsync(() ->
                transactionTemplate.executeWithoutResult(status -> {
                    stockService.release("r-109-a", new PaymentFailedPayload(109L, 7L, 4, "결제 실패"));
                    released.countDown();
                    await(commit);
                }));
        assertThat(released.await(10, TimeUnit.SECONDS)).isTrue();

        CompletableFuture<Void> second = CompletableFuture.runAsync(() ->
                stockService.release("r-109-b", new PaymentFailedPayload(109L, 7L, 4, "결제 실패")));
        Thread.sleep(300);
        assertThat(second).isNotDone();

        commit.countDown();
        first.get(10, TimeUnit.SECONDS);
        second.get(10, TimeUnit.SECONDS);

        assertThat(stockRepository.findById(7L).orElseThrow().getQuantity()).isEqualTo(10);
    }

    @Test
    void 주문이_취소되면_예약_수량만큼_복구하고_STOCK_RELEASED를_낸다() {
        stockRepository.save(new Stock(8L, 10));
        stockService.reserve("e-110", new OrderCreatedPayload(110L, 1L, 8L, 4, 20_000L));

        // 이벤트의 수량(9)은 믿지 않고 예약 기록(4)을 따른다.
        stockService.cancelReservation("c-110", new OrderCancelledPayload(110L, 8L, 9, "TIMEOUT"));

        assertThat(stockRepository.findById(8L).orElseThrow().getQuantity()).isEqualTo(10);
        assertThat(reservationRepository.findById(110L).orElseThrow().getStatus())
                .isEqualTo(ReservationStatus.RELEASED);
        assertThat(outboxOf(110L)).extracting(OutboxEvent::getEventType)
                .containsExactlyInAnyOrder("STOCK_RESERVED", "STOCK_RELEASED");
    }

    @Test
    void 결제_실패로_이미_복구한_주문은_취소가_와도_두_번_복구하지_않는다() {
        stockRepository.save(new Stock(9L, 10));
        stockService.reserve("e-111", new OrderCreatedPayload(111L, 1L, 9L, 4, 20_000L));
        stockService.release("r-111", new PaymentFailedPayload(111L, 9L, 4, "결제 실패"));

        stockService.cancelReservation("c-111", new OrderCancelledPayload(111L, 9L, 4, "TIMEOUT"));

        assertThat(stockRepository.findById(9L).orElseThrow().getQuantity()).isEqualTo(10);
        assertThat(outboxOf(111L)).extracting(OutboxEvent::getEventType)
                .containsExactlyInAnyOrder("STOCK_RESERVED", "STOCK_RELEASED");
    }

    @Test
    void 예약이_없는_주문의_취소는_무시한다() {
        stockRepository.save(new Stock(10L, 10));

        stockService.cancelReservation("c-112", new OrderCancelledPayload(112L, 10L, 4, "TIMEOUT"));

        assertThat(stockRepository.findById(10L).orElseThrow().getQuantity()).isEqualTo(10);
        assertThat(outboxOf(112L)).isEmpty();
    }

    private static void await(CountDownLatch latch) {
        try {
            latch.await(10, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
