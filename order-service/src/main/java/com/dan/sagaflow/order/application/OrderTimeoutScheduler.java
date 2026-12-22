package com.dan.sagaflow.order.application;

import com.dan.sagaflow.order.domain.Order;
import com.dan.sagaflow.order.domain.OrderRepository;
import java.time.Duration;
import java.time.LocalDateTime;
import java.util.List;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * 결과 이벤트가 오지 않아 CREATED에 멈춘 주문을 주기적으로 찾아 취소한다. (Day 55)
 *
 * <p>대상 조회와 취소를 다른 트랜잭션으로 나눈다. 한 트랜잭션으로 배치 전체를 취소하면 한 건만 실패해도
 * 모두 롤백되고, 배치가 끝날 때까지 잠금을 쥐고 있어 그 주문들의 결과 이벤트 처리가 기다리게 된다.
 *
 * <p>조회가 끝나면 잠금이 풀리므로 여러 인스턴스가 같은 주문을 가져갈 수 있다. 그래도
 * {@link OrderService#timeoutOrder}가 잠금을 걸고 상태를 다시 확인하므로 취소와 이벤트는 한 번만 일어난다.
 */
@Component
@ConditionalOnProperty(name = "order.timeout.enabled", havingValue = "true", matchIfMissing = true)
public class OrderTimeoutScheduler {

    private static final Logger log = LoggerFactory.getLogger(OrderTimeoutScheduler.class);

    private final OrderRepository orderRepository;
    private final OrderService orderService;
    private final TransactionTemplate transactionTemplate;
    private final Duration timeout;
    private final int batchSize;

    public OrderTimeoutScheduler(OrderRepository orderRepository,
                                 OrderService orderService,
                                 TransactionTemplate transactionTemplate,
                                 @Value("${order.timeout.after-seconds:300}") long afterSeconds,
                                 @Value("${order.timeout.batch-size:100}") int batchSize) {
        this.orderRepository = orderRepository;
        this.orderService = orderService;
        this.transactionTemplate = transactionTemplate;
        this.timeout = Duration.ofSeconds(afterSeconds);
        this.batchSize = batchSize;
    }

    /**
     * 한 번에 한 배치만 처리하고, 남은 주문은 다음 주기에 처리한다.
     * 가득 찼다고 바로 이어서 조회하면, 계속 실패하는 주문이 다시 조회되어 끝나지 않을 수 있다.
     */
    @Scheduled(fixedDelayString = "${order.timeout.interval-ms:10000}",
            initialDelayString = "${order.timeout.interval-ms:10000}")
    public void cancelTimedOutOrders() {
        LocalDateTime cutoff = LocalDateTime.now().minus(timeout);
        List<Long> orderIds = transactionTemplate.execute(status ->
                orderRepository.findTimedOutForUpdate(cutoff, batchSize).stream().map(Order::getId).toList());
        for (Long orderId : orderIds) {
            try {
                orderService.timeoutOrder(orderId);
            } catch (RuntimeException e) {
                // 이 주문은 롤백되어 CREATED로 남고 다음 주기에 다시 시도한다. 나머지 주문은 계속 처리한다.
                log.error("주문 타임아웃 처리 실패 orderId={}", orderId, e);
            }
        }
    }
}
