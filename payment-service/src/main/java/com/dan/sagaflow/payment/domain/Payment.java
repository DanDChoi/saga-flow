package com.dan.sagaflow.payment.domain;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.PrePersist;
import jakarta.persistence.Table;
import java.time.LocalDateTime;

/** 결제 시도 결과. 주문 하나에 결제 한 건이다. */
@Entity
@Table(name = "payment")
public class Payment {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(nullable = false)
    private Long orderId;

    /** 결제 금액 (원 단위) */
    @Column(nullable = false)
    private long amount;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false)
    private PaymentStatus status;

    /** 실패했을 때만 채워진다. */
    private String failureReason;

    @Column(nullable = false, updatable = false)
    private LocalDateTime createdAt;

    protected Payment() {
    }

    private Payment(Long orderId, long amount, PaymentStatus status, String failureReason) {
        this.orderId = orderId;
        this.amount = amount;
        this.status = status;
        this.failureReason = failureReason;
    }

    public static Payment completed(Long orderId, long amount) {
        return new Payment(orderId, amount, PaymentStatus.COMPLETED, null);
    }

    public static Payment failed(Long orderId, long amount, String reason) {
        return new Payment(orderId, amount, PaymentStatus.FAILED, reason);
    }

    /** 받은 결제를 환불 처리한다. COMPLETED가 아니면 상태를 그대로 두고 예외를 던진다. 실제 환불 요청은 호출한 쪽이 한다. */
    public void refund() {
        if (!status.canTransitionTo(PaymentStatus.REFUNDED)) {
            throw new IllegalStateException("환불할 수 없는 결제 orderId=%d status=%s".formatted(orderId, status));
        }
        this.status = PaymentStatus.REFUNDED;
    }

    /** 결제하기 전에 주문이 취소되었다는 표시. 받은 돈이 없으므로 금액은 0이다. (Day 64) */
    public static Payment cancelled(Long orderId) {
        return new Payment(orderId, 0, PaymentStatus.CANCELLED, null);
    }

    @PrePersist
    void onCreate() {
        this.createdAt = LocalDateTime.now();
    }

    public Long getId() {
        return id;
    }

    public Long getOrderId() {
        return orderId;
    }

    public long getAmount() {
        return amount;
    }

    public PaymentStatus getStatus() {
        return status;
    }

    public String getFailureReason() {
        return failureReason;
    }

    public LocalDateTime getCreatedAt() {
        return createdAt;
    }
}
