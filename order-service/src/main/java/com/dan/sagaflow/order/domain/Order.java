package com.dan.sagaflow.order.domain;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.PrePersist;
import jakarta.persistence.PreUpdate;
import jakarta.persistence.Table;
import java.time.LocalDateTime;

/** 주문. 단순화를 위해 주문 하나는 한 상품만 담는다. */
@Entity
@Table(name = "orders") // order는 SQL 예약어라 테이블명을 orders로 한다.
public class Order {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(nullable = false)
    private Long customerId;

    @Column(nullable = false)
    private Long productId;

    @Column(nullable = false)
    private int quantity;

    /** 총 결제 금액 (원 단위) */
    @Column(nullable = false)
    private long totalAmount;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false)
    private OrderStatus status;

    /** 클라이언트가 재시도해도 주문이 중복 생성되지 않도록 하는 키. 키 없이 만든 주문은 null. */
    @Column(unique = true, updatable = false)
    private String idempotencyKey;

    @Column(nullable = false, updatable = false)
    private LocalDateTime createdAt;

    @Column(nullable = false)
    private LocalDateTime updatedAt;

    protected Order() {
    }

    private Order(Long customerId, Long productId, int quantity, long totalAmount) {
        this.customerId = customerId;
        this.productId = productId;
        this.quantity = quantity;
        this.totalAmount = totalAmount;
        this.status = OrderStatus.CREATED;
    }

    /** 새 주문은 항상 CREATED 상태로 시작한다. */
    public static Order create(Long customerId, Long productId, int quantity, long totalAmount) {
        return new Order(customerId, productId, quantity, totalAmount);
    }

    /** 멱등 키를 가진 주문으로 만든다. 같은 키로 다시 요청이 오면 새로 만들지 않고 이 주문을 돌려준다. */
    public static Order create(Long customerId, Long productId, int quantity, long totalAmount, String idempotencyKey) {
        Order order = new Order(customerId, productId, quantity, totalAmount);
        order.idempotencyKey = idempotencyKey;
        return order;
    }

    /** 같은 내용의 주문 요청인지. 같은 멱등 키로 다른 내용이 오면 재시도가 아니라 잘못된 요청이다. */
    public boolean hasSameContent(Long customerId, Long productId, int quantity, long totalAmount) {
        return this.customerId.equals(customerId) && this.productId.equals(productId)
                && this.quantity == quantity && this.totalAmount == totalAmount;
    }

    /** 재고/결제가 모두 성공했을 때. */
    public void complete() {
        changeStatus(OrderStatus.COMPLETED);
    }

    /** Saga 중 어느 단계라도 실패했을 때. */
    public void cancel() {
        changeStatus(OrderStatus.CANCELLED);
    }

    /** 상태는 항상 이 메서드로만 바꾼다. 허용되지 않는 전이면 상태를 그대로 두고 예외를 던진다. */
    private void changeStatus(OrderStatus next) {
        if (!status.canTransitionTo(next)) {
            throw new InvalidOrderStatusTransitionException(id, status, next);
        }
        this.status = next;
    }

    @PrePersist
    void onCreate() {
        LocalDateTime now = LocalDateTime.now();
        this.createdAt = now;
        this.updatedAt = now;
    }

    @PreUpdate
    void onUpdate() {
        this.updatedAt = LocalDateTime.now();
    }

    public Long getId() {
        return id;
    }

    public Long getCustomerId() {
        return customerId;
    }

    public Long getProductId() {
        return productId;
    }

    public int getQuantity() {
        return quantity;
    }

    public long getTotalAmount() {
        return totalAmount;
    }

    public String getIdempotencyKey() {
        return idempotencyKey;
    }

    public OrderStatus getStatus() {
        return status;
    }

    public LocalDateTime getCreatedAt() {
        return createdAt;
    }

    public LocalDateTime getUpdatedAt() {
        return updatedAt;
    }
}
