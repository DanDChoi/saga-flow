package com.dan.sagaflow.inventory.domain;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.data.jpa.test.autoconfigure.DataJpaTest;
import org.springframework.boot.jpa.test.autoconfigure.TestEntityManager;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.test.context.ActiveProfiles;

@DataJpaTest
@ActiveProfiles("test")
class StockReservationRepositoryTest {

    @Autowired
    StockReservationRepository reservationRepository;

    @Autowired
    TestEntityManager entityManager;

    @Test
    void 예약을_저장하면_RESERVED로_조회된다() {
        reservationRepository.save(new StockReservation(1L, 100L, 3));
        entityManager.flush();
        entityManager.clear();

        StockReservation found = reservationRepository.findById(1L).orElseThrow();

        assertThat(found.getProductId()).isEqualTo(100L);
        assertThat(found.getQuantity()).isEqualTo(3);
        assertThat(found.getStatus()).isEqualTo(ReservationStatus.RESERVED);
    }

    @Test
    void 해제하면_RELEASED로_저장되고_다시_해제할_수_없다() {
        reservationRepository.saveAndFlush(new StockReservation(2L, 100L, 1));

        reservationRepository.findById(2L).orElseThrow().release();
        entityManager.flush();
        entityManager.clear();

        StockReservation found = reservationRepository.findById(2L).orElseThrow();
        assertThat(found.getStatus()).isEqualTo(ReservationStatus.RELEASED);
        assertThatThrownBy(found::release).isInstanceOf(IllegalStateException.class);
    }

    @Test
    void 같은_주문을_다시_저장하면_덮어쓰지_않고_실패한다() {
        reservationRepository.saveAndFlush(new StockReservation(3L, 100L, 1));
        entityManager.clear();

        assertThatThrownBy(() -> reservationRepository.saveAndFlush(new StockReservation(3L, 100L, 1)))
                .isInstanceOf(DataIntegrityViolationException.class);
    }
}
