package com.dan.sagaflow.payment.domain;

import org.springframework.data.jpa.repository.JpaRepository;

public interface PaymentRepository extends JpaRepository<Payment, Long> {

    /** 이 주문의 결제 기록(성공/실패/취소 표시)이 있는지. */
    boolean existsByOrderId(Long orderId);
}
