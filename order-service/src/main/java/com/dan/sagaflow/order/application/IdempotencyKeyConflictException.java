package com.dan.sagaflow.order.application;

import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.ResponseStatus;

/** 이미 사용한 Idempotency-Key로 다른 내용의 주문이 요청됐을 때. 재시도가 아니라 키 재사용 실수다. */
@ResponseStatus(HttpStatus.CONFLICT)
public class IdempotencyKeyConflictException extends RuntimeException {

    public IdempotencyKeyConflictException(String idempotencyKey) {
        super("이미 다른 내용의 주문에 사용된 Idempotency-Key 입니다: " + idempotencyKey);
    }
}
