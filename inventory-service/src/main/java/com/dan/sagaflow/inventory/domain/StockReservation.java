package com.dan.sagaflow.inventory.domain;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Id;
import jakarta.persistence.PostLoad;
import jakarta.persistence.PostPersist;
import jakarta.persistence.PrePersist;
import jakarta.persistence.PreUpdate;
import jakarta.persistence.Table;
import jakarta.persistence.Transient;
import java.time.LocalDateTime;
import org.springframework.data.domain.Persistable;

/**
 * 어떤 주문을 위해 재고를 얼마나 차감해 두었는지의 기록. (Day 56)
 *
 * <p>이 기록이 없으면 보상 이벤트의 수량만 믿고 재고를 늘려야 해서, 차감한 적 없는 주문이나
 * 이미 되돌린 주문도 또 복구할 수 있다. 기록을 보고 "RESERVED인 것만 한 번" 되돌리기 위한 것이다.
 *
 * <p>주문 하나는 한 상품만 담으므로 orderId를 PK로 쓴다. {@code ProcessedEvent}처럼 Persistable을 구현해
 * 같은 주문을 다시 저장하면 덮어쓰지 않고 PK 위반이 나게 한다. (RELEASED가 RESERVED로 되살아나지 않게)
 */
@Entity
@Table(name = "stock_reservation")
public class StockReservation implements Persistable<Long> {

    @Id
    private Long orderId;

    @Column(nullable = false, updatable = false)
    private Long productId;

    @Column(nullable = false, updatable = false)
    private int quantity;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false)
    private ReservationStatus status;

    @Column(nullable = false, updatable = false)
    private LocalDateTime createdAt;

    @Column(nullable = false)
    private LocalDateTime updatedAt;

    @Transient
    private boolean isNew = true;

    protected StockReservation() {
    }

    public StockReservation(Long orderId, Long productId, int quantity) {
        if (quantity <= 0) {
            throw new IllegalArgumentException("예약 수량은 1 이상이어야 합니다: " + quantity);
        }
        this.orderId = orderId;
        this.productId = productId;
        this.quantity = quantity;
        this.status = ReservationStatus.RESERVED;
    }

    /** 예약을 해제한다. 이미 해제한 예약이면 예외를 던진다. 재고 수량을 늘리는 것은 호출한 쪽이 한다. */
    public void release() {
        if (status != ReservationStatus.RESERVED) {
            throw new IllegalStateException("해제할 수 없는 예약 orderId=%d status=%s".formatted(orderId, status));
        }
        this.status = ReservationStatus.RELEASED;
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

    @PostLoad
    @PostPersist
    void markNotNew() {
        this.isNew = false;
    }

    @Override
    public Long getId() {
        return orderId;
    }

    @Override
    public boolean isNew() {
        return isNew;
    }

    public Long getOrderId() {
        return orderId;
    }

    public Long getProductId() {
        return productId;
    }

    public int getQuantity() {
        return quantity;
    }

    public ReservationStatus getStatus() {
        return status;
    }
}
