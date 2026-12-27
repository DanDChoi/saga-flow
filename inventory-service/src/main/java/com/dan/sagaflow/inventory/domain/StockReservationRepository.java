package com.dan.sagaflow.inventory.domain;

import jakarta.persistence.LockModeType;
import java.util.Optional;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Lock;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

/** PK가 orderId라서 findById(orderId)로 주문의 예약을 찾는다. */
public interface StockReservationRepository extends JpaRepository<StockReservation, Long> {

    /**
     * SELECT ... FOR UPDATE. 예약을 해제하려면 이걸로 읽어야 한다. (Day 59)
     * 잠금 없이 읽으면 동시에 온 두 해제 요청이 둘 다 RESERVED를 보고 재고를 두 번 늘릴 수 있다.
     */
    @Lock(LockModeType.PESSIMISTIC_WRITE)
    @Query("select r from StockReservation r where r.orderId = :orderId")
    Optional<StockReservation> findByOrderIdForUpdate(@Param("orderId") Long orderId);
}
