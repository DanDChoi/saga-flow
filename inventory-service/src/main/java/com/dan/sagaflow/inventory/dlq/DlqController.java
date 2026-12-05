package com.dan.sagaflow.inventory.dlq;

import java.util.List;
import java.util.Map;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/**
 * DLQ 운영용 API. 인증이 없으므로 학습용으로만 쓰고, 실제 서비스라면 반드시 내부망 제한이나 권한 검사가 필요하다.
 */
@RestController
@RequestMapping("/admin/dlq")
public class DlqController {

    private final DeadLetterReader reader;
    private final DlqReplayService replayService;

    public DlqController(DeadLetterReader reader, DlqReplayService replayService) {
        this.reader = reader;
        this.replayService = replayService;
    }

    /** 이 서비스의 DLQ에 쌓인 메시지 목록 */
    @GetMapping
    public List<DeadLetter> list() {
        return reader.readAll();
    }

    /** 목록에서 고른 메시지(토픽, 파티션, offset)를 다시 처리한다. 성공하면 200, 없으면 404, 다시 실패하면 422. */
    @PostMapping("/replay")
    public ResponseEntity<?> replay(@RequestParam String topic, @RequestParam int partition, @RequestParam long offset) {
        try {
            return replayService.replay(topic, partition, offset)
                    .<ResponseEntity<?>>map(ResponseEntity::ok)
                    .orElseGet(() -> ResponseEntity.notFound().build());
        } catch (RuntimeException e) {
            // 재처리도 실패했다. 메시지는 DLQ에 그대로 남아 있다.
            return ResponseEntity.status(HttpStatus.UNPROCESSABLE_ENTITY)
                    .body(Map.of("message", String.valueOf(e.getMessage()), "error", e.getClass().getSimpleName()));
        }
    }
}
