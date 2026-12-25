package com.dan.sagaflow.inventory.domain;

/** 재고 예약 상태. RESERVED(차감해 둠) → RELEASED(되돌림). RELEASED는 최종 상태다. */
public enum ReservationStatus {
    RESERVED,
    RELEASED
}
