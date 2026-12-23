package com.dan.sagaflow.inventory.domain;

import org.springframework.data.jpa.repository.JpaRepository;

/** PK가 orderId라서 findById(orderId)로 주문의 예약을 찾는다. */
public interface StockReservationRepository extends JpaRepository<StockReservation, Long> {
}
