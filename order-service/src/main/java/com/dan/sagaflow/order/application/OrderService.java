package com.dan.sagaflow.order.application;

import com.dan.sagaflow.common.event.EventEnvelope;
import com.dan.sagaflow.common.event.OrderCancelledPayload;
import com.dan.sagaflow.common.event.OrderCreatedPayload;
import com.dan.sagaflow.common.event.Topics;
import com.dan.sagaflow.order.api.CreateOrderRequest;
import com.dan.sagaflow.order.domain.Order;
import com.dan.sagaflow.order.domain.InvalidOrderStatusTransitionException;
import com.dan.sagaflow.order.domain.OrderRepository;
import com.dan.sagaflow.order.domain.OrderStatus;
import com.dan.sagaflow.order.outbox.OutboxWriter;
import java.util.Optional;
import java.util.function.Consumer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class OrderService {

    private static final Logger log = LoggerFactory.getLogger(OrderService.class);

    private final OrderRepository orderRepository;
    private final OutboxWriter outboxWriter;

    public OrderService(OrderRepository orderRepository, OutboxWriter outboxWriter) {
        this.orderRepository = orderRepository;
        this.outboxWriter = outboxWriter;
    }

    /** 주문 생성 결과. created가 false면 같은 Idempotency-Key의 기존 주문을 그대로 돌려준 것(재시도)이다. */
    public record CreateOrderResult(Order order, boolean created) {
    }

    @Transactional
    public Order createOrder(CreateOrderRequest request) {
        return createOrder(request, null).order();
    }

    /**
     * 주문을 만든다. idempotencyKey가 있고 이미 같은 키의 주문이 있으면 새로 만들지 않고 그 주문을 돌려준다.
     * 같은 키로 다른 내용이 오면 IdempotencyKeyConflictException.
     *
     * <p>거의 동시에 같은 키가 두 번 들어오면 둘 다 "없음"으로 볼 수 있지만, 키의 unique 제약 때문에
     * 한쪽 insert가 실패한다. 그 처리는 호출한 쪽(컨트롤러)이 {@link #findExisting}로 마무리한다.
     */
    @Transactional
    public CreateOrderResult createOrder(CreateOrderRequest request, String idempotencyKey) {
        long totalAmount = Math.multiplyExact(request.unitPrice(), (long) request.quantity());
        if (idempotencyKey != null) {
            Optional<CreateOrderResult> existing = findExisting(idempotencyKey, request);
            if (existing.isPresent()) {
                return existing.get();
            }
        }
        Order order = Order.create(request.customerId(), request.productId(), request.quantity(), totalAmount,
                idempotencyKey);
        Order saved = orderRepository.save(order);
        // Kafka로 바로 보내지 않고 같은 트랜잭션에서 outbox에 기록한다. 실제 발행은 릴레이가 맡는다. (Day 25)
        String key = String.valueOf(saved.getId()); // 같은 주문의 이벤트는 같은 파티션 -> 순서 보장
        outboxWriter.append(Topics.ORDER_EVENTS, EventEnvelope.of(OrderCreatedPayload.EVENT_TYPE, key,
                new OrderCreatedPayload(saved.getId(), saved.getCustomerId(), saved.getProductId(),
                        saved.getQuantity(), saved.getTotalAmount())));
        return new CreateOrderResult(saved, true);
    }

    /** 같은 멱등 키의 주문이 있으면 재시도 결과로 돌려준다. 내용이 다르면 충돌 예외. */
    @Transactional(readOnly = true)
    public Optional<CreateOrderResult> findExisting(String idempotencyKey, CreateOrderRequest request) {
        long totalAmount = Math.multiplyExact(request.unitPrice(), (long) request.quantity());
        return orderRepository.findByIdempotencyKey(idempotencyKey).map(order -> {
            if (!order.hasSameContent(request.customerId(), request.productId(), request.quantity(), totalAmount)) {
                throw new IdempotencyKeyConflictException(idempotencyKey);
            }
            return new CreateOrderResult(order, false);
        });
    }

    @Transactional
    public void completeOrder(Long orderId) {
        changeStatus(orderId, Order::complete);
    }

    @Transactional
    public void cancelOrder(Long orderId) {
        changeStatus(orderId, Order::cancel);
    }

    /**
     * 결과 이벤트가 오지 않아 멈춘 주문을 타임아웃으로 취소하고, 같은 트랜잭션에서 ORDER_CANCELLED를 outbox에 기록한다. (Day 53)
     *
     * <p>{@link #cancelOrder}와 다른 점: 재고 부족/결제 실패로 인한 취소는 다른 서비스가 이미 알고 있지만,
     * 타임아웃 취소는 order-service만 안다. 그래서 이벤트를 내야 inventory/payment가 자기가 한 일을 되돌릴 수 있다.
     * 주문 상태 변경과 이벤트 기록이 같은 트랜잭션이라 "취소는 됐는데 이벤트가 없는" 일이 없다.
     *
     * <p>경합 (Day 54): 타임아웃 대상으로 조회한 뒤 여기 오기 전에 결과 이벤트가 먼저 처리되어 주문이 이미 끝났을 수 있다.
     * 이는 정상적인 경합이라 예외가 아니라 "할 일 없음"으로 보고 false를 돌려준다. 이벤트도 내지 않는다.
     * 잠금을 걸고 읽으므로, 동시에 처리 중인 결과 이벤트와는 한쪽이 끝난 뒤 순서대로 판단한다.
     *
     * @return 실제로 타임아웃 취소했으면 true
     */
    @Transactional
    public boolean timeoutOrder(Long orderId) {
        Order order = orderRepository.findByIdForUpdate(orderId).orElse(null);
        if (order == null) {
            log.warn("타임아웃 처리할 주문이 없음 orderId={}", orderId);
            return false;
        }
        if (order.getStatus() != OrderStatus.CREATED) {
            log.info("이미 끝난 주문이라 타임아웃 취소하지 않음 orderId={} status={}", orderId, order.getStatus());
            return false;
        }
        order.cancel();
        outboxWriter.append(Topics.ORDER_EVENTS, EventEnvelope.of(OrderCancelledPayload.EVENT_TYPE,
                String.valueOf(order.getId()),
                new OrderCancelledPayload(order.getId(), order.getProductId(), order.getQuantity(),
                        OrderCancelledPayload.REASON_TIMEOUT)));
        log.warn("결과 이벤트가 오지 않아 타임아웃으로 주문 취소 orderId={}", order.getId());
        return true;
    }

    /**
     * 늦게 도착했거나 중복된 이벤트로 허용되지 않는 전이가 요청될 수 있다.
     * 이는 재시도해도 결과가 같은 일이므로 예외를 밖으로 던지지 않고 경고만 남긴다.
     */
    private void changeStatus(Long orderId, Consumer<Order> change) {
        // 타임아웃 취소와 동시에 처리될 수 있어 잠금을 걸고 읽는다. (Day 54, findByIdForUpdate 참고)
        orderRepository.findByIdForUpdate(orderId).ifPresentOrElse(order -> {
            try {
                change.accept(order);
            } catch (InvalidOrderStatusTransitionException e) {
                log.warn("주문 상태 전이 무시: {}", e.getMessage());
            }
        }, () -> log.warn("상태를 바꿀 주문이 없음 orderId={}", orderId));
    }
}
