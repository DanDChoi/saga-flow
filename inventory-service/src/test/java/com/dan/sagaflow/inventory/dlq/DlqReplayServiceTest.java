package com.dan.sagaflow.inventory.dlq;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import com.dan.sagaflow.inventory.application.OrderEventConsumer;
import com.dan.sagaflow.inventory.application.PaymentEventConsumer;
import java.util.Optional;
import org.junit.jupiter.api.Test;

class DlqReplayServiceTest {

    DeadLetterReader reader = mock(DeadLetterReader.class);
    OrderEventConsumer orderEventConsumer = mock(OrderEventConsumer.class);
    PaymentEventConsumer paymentEventConsumer = mock(PaymentEventConsumer.class);
    DlqReplayService service = new DlqReplayService(reader, orderEventConsumer, paymentEventConsumer);

    DeadLetter deadLetter(String originalTopic) {
        return new DeadLetter("dlt", 0, 5, "7", "{\"원본\":\"메시지\"}", originalTopic, "락 경합");
    }

    @Test
    void 주문_이벤트는_주문_컨슈머로_다시_처리한다() {
        when(reader.read("dlt", 0, 5)).thenReturn(Optional.of(deadLetter("order-events")));

        assertThat(service.replay("dlt", 0, 5)).isPresent();

        verify(orderEventConsumer).onOrderEvent("{\"원본\":\"메시지\"}");
        verifyNoInteractions(paymentEventConsumer);
    }

    @Test
    void 결제_이벤트는_결제_컨슈머로_다시_처리한다() {
        when(reader.read("dlt", 0, 5)).thenReturn(Optional.of(deadLetter("payment-events")));

        service.replay("dlt", 0, 5);

        verify(paymentEventConsumer).onPaymentEvent("{\"원본\":\"메시지\"}");
        verifyNoInteractions(orderEventConsumer);
    }

    @Test
    void 해당_위치에_메시지가_없으면_아무것도_처리하지_않고_empty다() {
        when(reader.read("dlt", 0, 5)).thenReturn(Optional.empty());

        assertThat(service.replay("dlt", 0, 5)).isEmpty();

        verifyNoInteractions(orderEventConsumer, paymentEventConsumer);
    }

    @Test
    void 다시_처리해도_실패하면_예외가_그대로_올라간다() {
        when(reader.read("dlt", 0, 5)).thenReturn(Optional.of(deadLetter("order-events")));
        doThrow(new IllegalStateException("또 실패")).when(orderEventConsumer).onOrderEvent("{\"원본\":\"메시지\"}");

        assertThatThrownBy(() -> service.replay("dlt", 0, 5)).hasMessage("또 실패");
    }

    @Test
    void 원본_토픽을_알_수_없으면_재처리하지_않고_예외다() {
        when(reader.read("dlt", 0, 5)).thenReturn(Optional.of(deadLetter(null)));

        assertThatThrownBy(() -> service.replay("dlt", 0, 5)).isInstanceOf(IllegalStateException.class);

        verifyNoInteractions(orderEventConsumer, paymentEventConsumer);
    }
}
