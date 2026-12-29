package com.dan.sagaflow.inventory.application;

import com.dan.sagaflow.common.event.EventEnvelope;
import com.dan.sagaflow.common.event.OrderCancelledPayload;
import com.dan.sagaflow.common.event.OrderCreatedPayload;
import com.dan.sagaflow.common.event.PaymentFailedPayload;
import com.dan.sagaflow.common.event.StockFailedPayload;
import com.dan.sagaflow.common.event.StockReleasedPayload;
import com.dan.sagaflow.common.event.StockReservedPayload;
import com.dan.sagaflow.common.event.Topics;
import com.dan.sagaflow.inventory.domain.InsufficientStockException;
import com.dan.sagaflow.inventory.domain.ReservationStatus;
import com.dan.sagaflow.inventory.domain.Stock;
import com.dan.sagaflow.inventory.domain.StockRepository;
import com.dan.sagaflow.inventory.domain.StockReservation;
import com.dan.sagaflow.inventory.domain.StockReservationRepository;
import com.dan.sagaflow.inventory.idempotency.ProcessedEvent;
import com.dan.sagaflow.inventory.idempotency.ProcessedEventRepository;
import com.dan.sagaflow.inventory.outbox.OutboxWriter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/**
 * 재고 변경과 그 결과 이벤트(outbox 기록)를 한 트랜잭션으로 처리한다.
 * 재고만 바뀌고 이벤트가 사라지거나, 이벤트만 나가고 재고가 안 바뀌는 일이 없다.
 */
@Service
public class StockService {

    private static final Logger log = LoggerFactory.getLogger(StockService.class);

    private final StockRepository stockRepository;
    private final OutboxWriter outboxWriter;
    private final ProcessedEventRepository processedEventRepository;

    private final StockReservationRepository reservationRepository;

    public StockService(StockRepository stockRepository, OutboxWriter outboxWriter,
                        ProcessedEventRepository processedEventRepository,
                        StockReservationRepository reservationRepository) {
        this.reservationRepository = reservationRepository;
        this.stockRepository = stockRepository;
        this.outboxWriter = outboxWriter;
        this.processedEventRepository = processedEventRepository;
    }

    /**
     * 주문 수량만큼 재고를 확보(차감)하고, 예약 기록을 남기고, STOCK_RESERVED를 기록한다.
     * 재고가 부족하거나 상품이 없으면 재고는 그대로 두고 STOCK_FAILED를 기록한다.
     * 재고 부족은 예상 가능한 정상 결과라 예외로 올리지 않는다. (예외를 올리면 트랜잭션이 롤백되어 이벤트도 사라진다)
     *
     * <p>멱등: 이미 처리한 eventId(= 중복 전달된 메시지)면 아무것도 하지 않는다.
     */
    @Transactional
    public void reserve(String eventId, OrderCreatedPayload order) {
        if (alreadyProcessed(eventId, "ORDER_CREATED")) {
            return;
        }
        String key = String.valueOf(order.orderId());
        try {
            Stock stock = stockRepository.findByProductIdForUpdate(order.productId())
                    .orElseThrow(() -> new InsufficientStockException(order.productId(), order.quantity(), 0));
            stock.decrease(order.quantity());
            // 차감과 같은 트랜잭션에 남겨, "차감됐는데 예약 기록이 없는" 일이 없게 한다. (Day 57)
            reservationRepository.save(new StockReservation(order.orderId(), order.productId(), order.quantity()));
            outboxWriter.append(Topics.INVENTORY_EVENTS, EventEnvelope.of(StockReservedPayload.EVENT_TYPE, key,
                    new StockReservedPayload(order.orderId(), order.productId(), order.quantity(), order.totalAmount())));
            log.info("재고 차감 완료 orderId={}", order.orderId());
        } catch (InsufficientStockException e) {
            log.warn("재고 차감 실패 orderId={} reason={}", order.orderId(), e.getMessage());
            outboxWriter.append(Topics.INVENTORY_EVENTS, EventEnvelope.of(StockFailedPayload.EVENT_TYPE, key,
                    new StockFailedPayload(order.orderId(), order.productId(), e.getMessage())));
        }
    }

    /**
     * 결제 실패로 차감했던 재고를 되돌리고(보상) STOCK_RELEASED를 기록한다.
     * 예약 기록이 없는 주문은 차감한 적이 없으므로 아무것도 되돌리지 않고 이벤트도 내지 않는다. (Day 58)
     * 이미 RELEASED인 예약도 마찬가지로 건너뛴다. 복구하면 예약을 RELEASED로 바꾼다. (Day 59)
     * 예약이 있는데 재고 행이 없으면 상태가 잘못된 것이라 예외를 던진다.
     *
     * <p>멱등: 이미 처리한 eventId면 아무것도 하지 않는다. (재고가 두 번 복구되면 없던 재고가 생긴다)
     */
    @Transactional
    public void release(String eventId, PaymentFailedPayload failed) {
        if (alreadyProcessed(eventId, PaymentFailedPayload.EVENT_TYPE)) {
            return;
        }
        restoreReserved(failed.orderId(), "결제 실패");
    }

    /**
     * 주문이 취소되었을 때 예약해 둔 재고를 되돌리고 STOCK_RELEASED를 기록한다. (Day 61)
     * 예약이 없거나(재고 부족 등) 이미 해제됐으면 아무것도 하지 않는다.
     * 복구 상품과 수량은 이벤트가 아니라 예약 기록을 따른다.
     *
     * <p>멱등: 이미 처리한 eventId면 아무것도 하지 않는다.
     */
    @Transactional
    public void cancelReservation(String eventId, OrderCancelledPayload cancelled) {
        if (alreadyProcessed(eventId, OrderCancelledPayload.EVENT_TYPE)) {
            return;
        }
        restoreReserved(cancelled.orderId(), "주문 취소(" + cancelled.reason() + ")");
    }

    /**
     * 주문의 RESERVED 예약을 해제하고 재고를 되돌린다. 결제 실패와 주문 취소가 같이 쓴다.
     * 둘은 서로 다른 토픽에서 동시에 올 수 있어, 예약 행을 잠그고 읽어 한 번만 복구한다.
     * 호출자의 트랜잭션 안에서 실행된다.
     */
    private void restoreReserved(Long orderId, String cause) {
        // 재시도해도 결과가 같으므로 예외를 던지지 않는다. 처리한 이벤트 기록은 그대로 커밋한다.
        StockReservation reservation = reservationRepository.findByOrderIdForUpdate(orderId).orElse(null);
        if (reservation == null) {
            log.warn("예약 기록이 없어 재고를 복구하지 않음 orderId={} cause={}", orderId, cause);
            return;
        }
        // eventId가 달라 processed_event로는 걸러지지 않는 중복 해제를 예약 상태로 막는다.
        if (reservation.getStatus() == ReservationStatus.RELEASED) {
            log.info("이미 해제한 예약이라 재고를 복구하지 않음 orderId={} cause={}", orderId, cause);
            return;
        }
        Stock stock = stockRepository.findByProductIdForUpdate(reservation.getProductId())
                .orElseThrow(() -> new IllegalStateException(
                        "복구할 재고 행이 없음 productId=" + reservation.getProductId()));
        stock.increase(reservation.getQuantity());
        reservation.release();
        outboxWriter.append(Topics.INVENTORY_EVENTS, EventEnvelope.of(StockReleasedPayload.EVENT_TYPE,
                String.valueOf(orderId),
                new StockReleasedPayload(orderId, reservation.getProductId(), reservation.getQuantity())));
        log.info("재고 복구 orderId={} productId={} quantity={} cause={}",
                orderId, reservation.getProductId(), reservation.getQuantity(), cause);
    }

    /**
     * 이 eventId를 처리했다고 기록하고, 이미 기록돼 있었으면 true를 돌려준다.
     *
     * <p>기록은 호출자의 트랜잭션에 참여하므로 재고 변경과 함께 커밋/롤백된다.
     * 거의 동시에 같은 이벤트가 두 번 들어오면 둘 다 "없음"으로 볼 수 있지만, PK 제약 때문에
     * 한쪽의 insert는 실패하고 그 트랜잭션(재고 변경 포함)은 통째로 롤백된다. 재전달 때 건너뛰게 된다.
     */
    private boolean alreadyProcessed(String eventId, String eventType) {
        if (processedEventRepository.existsById(eventId)) {
            log.info("이미 처리한 이벤트라 건너뜀 eventId={} type={}", eventId, eventType);
            return true;
        }
        processedEventRepository.saveAndFlush(new ProcessedEvent(eventId, eventType));
        return false;
    }
}
