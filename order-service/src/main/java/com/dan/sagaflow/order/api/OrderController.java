package com.dan.sagaflow.order.api;

import com.dan.sagaflow.order.application.OrderService;
import com.dan.sagaflow.order.application.OrderService.CreateOrderResult;
import jakarta.validation.Valid;
import java.net.URI;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/orders")
public class OrderController {

    private final OrderService orderService;

    public OrderController(OrderService orderService) {
        this.orderService = orderService;
    }

    /**
     * 주문 생성. Idempotency-Key 헤더를 주면 같은 키의 재시도는 주문을 새로 만들지 않는다.
     * 처음 만들면 201, 같은 키로 다시 요청하면 200과 함께 처음에 만든 주문을 돌려준다.
     */
    @PostMapping
    public ResponseEntity<OrderResponse> createOrder(
            @RequestHeader(value = "Idempotency-Key", required = false) String idempotencyKey,
            @Valid @RequestBody CreateOrderRequest request) {
        String key = (idempotencyKey == null || idempotencyKey.isBlank()) ? null : idempotencyKey;

        CreateOrderResult result;
        try {
            result = orderService.createOrder(request, key);
        } catch (DataIntegrityViolationException e) {
            // 같은 키의 요청이 동시에 들어와 다른 요청이 먼저 저장했다. 그 주문을 돌려준다.
            if (key == null) {
                throw e;
            }
            result = orderService.findExisting(key, request).orElseThrow(() -> e);
        }

        URI location = URI.create("/orders/" + result.order().getId());
        OrderResponse body = OrderResponse.from(result.order());
        return result.created() ? ResponseEntity.created(location).body(body) : ResponseEntity.ok().location(location).body(body);
    }
}
