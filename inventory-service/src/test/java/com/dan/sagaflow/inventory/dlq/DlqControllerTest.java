package com.dan.sagaflow.inventory.dlq;

import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;

@SpringBootTest
@AutoConfigureMockMvc
@ActiveProfiles("test")
class DlqControllerTest {

    static final DeadLetter DEAD_LETTER =
            new DeadLetter("order-events.inventory-service.DLT", 0, 3, "7", "{}", "order-events", "락 경합");

    @Autowired
    MockMvc mockMvc;

    @MockitoBean
    DeadLetterReader reader;

    @MockitoBean
    DlqReplayService replayService;

    @Test
    void DLQ_목록을_조회한다() throws Exception {
        when(reader.readAll()).thenReturn(List.of(DEAD_LETTER));

        mockMvc.perform(get("/admin/dlq"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$[0].offset").value(3))
                .andExpect(jsonPath("$[0].originalTopic").value("order-events"))
                .andExpect(jsonPath("$[0].exceptionMessage").value("락 경합"));
    }

    @Test
    void 재처리에_성공하면_200이다() throws Exception {
        when(replayService.replay(DEAD_LETTER.dlqTopic(), 0, 3)).thenReturn(Optional.of(DEAD_LETTER));

        mockMvc.perform(post("/admin/dlq/replay")
                        .param("topic", DEAD_LETTER.dlqTopic()).param("partition", "0").param("offset", "3"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.offset").value(3));
    }

    @Test
    void 해당_위치에_메시지가_없으면_404다() throws Exception {
        when(replayService.replay("dlt", 0, 9)).thenReturn(Optional.empty());

        mockMvc.perform(post("/admin/dlq/replay").param("topic", "dlt").param("partition", "0").param("offset", "9"))
                .andExpect(status().isNotFound());
    }

    @Test
    void 재처리가_다시_실패하면_422와_사유를_돌려준다() throws Exception {
        doThrow(new IllegalStateException("또 실패")).when(replayService).replay("dlt", 0, 3);

        mockMvc.perform(post("/admin/dlq/replay").param("topic", "dlt").param("partition", "0").param("offset", "3"))
                .andExpect(status().isUnprocessableEntity())
                .andExpect(jsonPath("$.message").value("또 실패"))
                .andExpect(jsonPath("$.error").value("IllegalStateException"));
    }
}
