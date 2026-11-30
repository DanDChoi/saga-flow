package com.dan.sagaflow.order.api;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.tuple;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.dan.sagaflow.order.domain.Order;
import com.dan.sagaflow.order.domain.OrderRepository;
import com.dan.sagaflow.order.domain.OrderStatus;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.http.MediaType;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.web.servlet.MockMvc;

@SpringBootTest
@AutoConfigureMockMvc
@ActiveProfiles("test")
class OrderControllerTest {

    @Autowired
    MockMvc mockMvc;

    @Autowired
    OrderRepository orderRepository;

    @Test
    void 주문을_생성하면_201과_함께_CREATED_상태로_저장된다() throws Exception {
        mockMvc.perform(post("/orders")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"customerId": 1, "productId": 100, "quantity": 3, "unitPrice": 5000}
                                """))
                .andExpect(status().isCreated())
                .andExpect(header().exists("Location"))
                .andExpect(jsonPath("$.orderId").isNumber())
                .andExpect(jsonPath("$.totalAmount").value(15000))
                .andExpect(jsonPath("$.status").value("CREATED"));

        assertThat(orderRepository.findAll())
                .extracting(Order::getStatus, Order::getTotalAmount)
                .contains(tuple(OrderStatus.CREATED, 15000L));
    }

    @Test
    void 수량이_1보다_작으면_400이다() throws Exception {
        mockMvc.perform(post("/orders")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"customerId": 1, "productId": 100, "quantity": 0, "unitPrice": 5000}
                                """))
                .andExpect(status().isBadRequest());
    }

    @Test
    void 필수값이_없으면_400이다() throws Exception {
        mockMvc.perform(post("/orders")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"productId": 100, "quantity": 1, "unitPrice": 5000}
                                """))
                .andExpect(status().isBadRequest());
    }

    static final String BODY = """
            {"customerId": 1, "productId": 100, "quantity": 3, "unitPrice": 5000}
            """;

    long countByKey(String key) {
        return orderRepository.findAll().stream().filter(o -> key.equals(o.getIdempotencyKey())).count();
    }

    @Test
    void 같은_Idempotency_Key로_재시도하면_주문은_하나이고_처음_주문을_그대로_돌려준다() throws Exception {
        String first = mockMvc.perform(post("/orders").header("Idempotency-Key", "key-retry")
                        .contentType(MediaType.APPLICATION_JSON).content(BODY))
                .andExpect(status().isCreated())
                .andReturn().getResponse().getContentAsString();

        String second = mockMvc.perform(post("/orders").header("Idempotency-Key", "key-retry")
                        .contentType(MediaType.APPLICATION_JSON).content(BODY))
                .andExpect(status().isOk())
                .andExpect(header().exists("Location"))
                .andReturn().getResponse().getContentAsString();

        assertThat(second).isEqualTo(first);
        assertThat(countByKey("key-retry")).isEqualTo(1);
    }

    @Test
    void 같은_Key로_다른_내용을_보내면_409이고_주문은_늘지_않는다() throws Exception {
        mockMvc.perform(post("/orders").header("Idempotency-Key", "key-conflict")
                        .contentType(MediaType.APPLICATION_JSON).content(BODY))
                .andExpect(status().isCreated());

        mockMvc.perform(post("/orders").header("Idempotency-Key", "key-conflict")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"customerId": 1, "productId": 100, "quantity": 4, "unitPrice": 5000}
                                """))
                .andExpect(status().isConflict());

        assertThat(countByKey("key-conflict")).isEqualTo(1);
    }

    @Test
    void 키가_없으면_매번_새_주문이_만들어진다() throws Exception {
        long before = orderRepository.count();

        for (int i = 0; i < 2; i++) {
            mockMvc.perform(post("/orders").contentType(MediaType.APPLICATION_JSON).content(BODY))
                    .andExpect(status().isCreated());
        }

        assertThat(orderRepository.count()).isEqualTo(before + 2);
    }

    @Test
    void 같은_Key의_요청이_동시에_들어와도_주문은_하나만_만들어진다() throws Exception {
        CountDownLatch start = new CountDownLatch(1);
        ExecutorService executor = Executors.newFixedThreadPool(2);
        try {
            List<Future<Integer>> results = new ArrayList<>();
            for (int i = 0; i < 2; i++) {
                results.add(executor.submit(() -> {
                    start.await();
                    return mockMvc.perform(post("/orders").header("Idempotency-Key", "key-race")
                                    .contentType(MediaType.APPLICATION_JSON).content(BODY))
                            .andReturn().getResponse().getStatus();
                }));
            }
            start.countDown();

            List<Integer> statuses = new ArrayList<>();
            for (Future<Integer> result : results) {
                statuses.add(result.get(30, TimeUnit.SECONDS));
            }
            // 한쪽은 새로 만들었고(201) 다른 쪽은 그 주문을 돌려받는다(200).
            assertThat(statuses).containsExactlyInAnyOrder(201, 200);
        } finally {
            executor.shutdownNow();
        }

        assertThat(countByKey("key-race")).isEqualTo(1);
    }
}
