# saga-flow

Kafka 기반 이벤트 드리븐 주문 처리 파이프라인. 주문 생성 → 재고 차감 → 결제 → 알림을 각 단계별 이벤트로 분리하고, Saga 패턴으로 실패 시 보상 트랜잭션을 처리한다.

## 학습 목표

- Kafka Producer/Consumer, 컨슈머 그룹
- Outbox 패턴 (DB 트랜잭션과 이벤트 발행의 원자성 보장)
- Saga 패턴 (분산 트랜잭션의 보상 처리)
- 멱등성 처리 (중복 이벤트 방지)
- 재시도 정책 + DLQ(Dead Letter Queue)

## 상태

구현 완료: 정상 흐름, Saga 보상 트랜잭션(코레오그래피), Outbox, 멱등 Consumer, 재시도 + DLQ + 비차단 재시도 토픽, 파티션 키 순서 보장, 메트릭/로그 추적, Dockerfile + compose, 오래된 outbox/processed_event 정리.
통합 테스트(Testcontainers)와 컨테이너 실행은 Docker가 있는 환경에서 직접 확인해야 한다.

면접 대비 정리: [docs/interview-notes.md](docs/interview-notes.md)

## 아키텍처

서비스는 서로 직접 호출하지 않고 Kafka 토픽으로만 이벤트를 주고받는다(코레오그래피 Saga). 각 서비스는 자기 DB만 쓰고, 이벤트는 DB 트랜잭션 안에서 outbox 테이블에 먼저 적은 뒤 릴레이가 Kafka로 발행한다.

```mermaid
flowchart LR
    client([Client]) -->|POST /orders| order

    subgraph order-service
        order[주문 + outbox]
    end
    subgraph inventory-service
        inventory[재고 + outbox]
    end
    subgraph payment-service
        payment[결제 + outbox]
    end
    subgraph notification-service
        notification[알림 기록]
    end

    order -- "ORDER_CREATED" --> oe[(order-events)]
    oe --> inventory
    inventory -- "STOCK_RESERVED / STOCK_FAILED / STOCK_RELEASED" --> ie[(inventory-events)]
    ie --> payment
    ie -- "STOCK_FAILED → CANCELLED" --> order
    payment -- "PAYMENT_COMPLETED / PAYMENT_FAILED" --> pe[(payment-events)]
    pe -- "COMPLETED / CANCELLED" --> order
    pe -- "PAYMENT_FAILED → 재고 복구" --> inventory
    ie --> notification
    pe --> notification
```

| 단계 | 정상 흐름 | 실패 시 보상 |
| --- | --- | --- |
| 주문 생성 | `ORDER_CREATED` 발행 (주문 `CREATED`) | - |
| 재고 차감 | `STOCK_RESERVED` | 재고 부족: `STOCK_FAILED` → 주문 `CANCELLED` (되돌릴 것 없음) |
| 결제 | `PAYMENT_COMPLETED` → 주문 `COMPLETED` | `PAYMENT_FAILED` → 재고 복구(`STOCK_RELEASED`) + 주문 `CANCELLED` |

핵심 장치:

- **Outbox**: 주문/재고/결제 저장과 이벤트 기록이 같은 트랜잭션이라 "DB는 커밋됐는데 발행은 안 됨"이 생기지 않는다. 릴레이는 `FOR UPDATE SKIP LOCKED`로 여러 인스턴스가 겹치지 않게 가져간다.
- **멱등성**: Consumer는 `processed_event`에 eventId를 기록해 중복 이벤트를 건너뛰고, 주문 API는 `Idempotency-Key`를 받는다. Producer는 `acks=all` + `enable.idempotence`.
- **정리**: 발행이 끝난 outbox 행(기본 7일)과 처리 기록 processed_event(기본 14일)는 주기적으로 배치로 지운다. 미발행 outbox 행은 절대 지우지 않고, processed_event 보관 기간은 Kafka 토픽 retention(기본 7일)보다 길어야 한다(아니면 서비스가 기동하지 않는다). 설정은 `outbox.cleanup.*`, `processed-event.cleanup.*`.
- **순서**: 모든 메시지 키가 `orderId`라서 한 주문의 이벤트는 같은 파티션에서 순서대로 처리된다.
- **실패 처리**: 백오프 재시도 → 재시도 불가 예외는 즉시, 소진되면 `원본토픽.컨슈머그룹.DLT`로 보낸다. notification-service는 `@RetryableTopic` 비차단 재시도.

## 로컬 인프라 실행

```bash
docker compose up -d
```

- Kafka (KRaft, 단일 브로커): `localhost:9092`
- Kafka UI: http://localhost:8989
- PostgreSQL: `localhost:5432` (user/password: `saga`/`saga`)
  - 서비스별 DB: `order_db`, `inventory_db`, `payment_db`, `notification_db`
  - 초기화 스크립트는 최초 기동 시에만 실행된다. 다시 만들려면 `docker compose down -v`

### 서비스까지 컨테이너로 실행

기본 `docker compose up -d`는 인프라만 띄운다(서비스는 `bootRun`으로 직접 실행). 네 서비스까지 전부 컨테이너로 띄우려면 `app` 프로필을 켠다.

```bash
docker compose --profile app up -d --build
```

- 이미지는 루트의 `Dockerfile` 하나로 네 서비스를 만든다(빌드 인자 `SERVICE`). 1단계에서 JDK로 `bootJar`를 만들고, 2단계에서 JRE만 담은 가벼운 이미지에 jar만 복사한다. 테스트는 이미지 빌드에서 건너뛴다.
- 컨테이너 안의 `localhost`는 자기 자신이라, compose가 `SPRING_KAFKA_BOOTSTRAP_SERVERS=kafka:29092`, `SPRING_DATASOURCE_URL=jdbc:postgresql://postgres:5432/<db>`로 접속 주소를 도커 네트워크 이름으로 덮어쓴다. `application.yml`은 그대로다.
- 포트는 그대로 order 8081, inventory 8082, payment 8083, notification 8084다. 로컬에서 `bootRun`으로 띄운 서비스와 동시에 쓰면 포트가 겹친다.
- 서비스가 Kafka/DB보다 먼저 떠서 실패하면 `restart: on-failure`로 다시 시도한다. 로그는 `docker compose logs -f order-service`로 본다.
- 로컬 PostgreSQL이 5432를 쓰고 있으면 compose의 postgres가 뜨지 않는다(아래 "문제가 생기면" 참고).

## 전체 흐름 수동 검증

```
POST /orders ─▶ order-service ──ORDER_CREATED──▶ inventory-service ──STOCK_RESERVED──▶ payment-service
                     ▲                                  │ STOCK_FAILED                       │
                     └──────────── PAYMENT_COMPLETED / PAYMENT_FAILED ───────────────────────┘
                                    (notification-service는 결과 이벤트를 구독해 알림 기록)
```

| 서비스 | 포트 | DB | 구독 토픽 | 발행 토픽 |
|---|---|---|---|---|
| order-service | 8081 | `order_db` | `inventory-events`, `payment-events` | `order-events` |
| inventory-service | 8082 | `inventory_db` | `order-events`, `payment-events` | `inventory-events` |
| payment-service | 8083 | `payment_db` | `inventory-events` | `payment-events` |
| notification-service | 8084 | `notification_db` | `inventory-events`, `payment-events` | - |

### 1. 준비

```bash
docker compose up -d
```

서비스 4개를 각각 별도 터미널에서 실행한다. (테이블은 각 서비스가 기동할 때 만든다)

```bash
./gradlew :order-service:bootRun
./gradlew :inventory-service:bootRun
./gradlew :payment-service:bootRun
./gradlew :notification-service:bootRun
```

`inventory-service`가 뜬 뒤 재고를 넣는다. (상품 100번 재고 10개)

```bash
docker exec saga-postgres psql -U saga -d inventory_db \
  -c "INSERT INTO stock (product_id, quantity) VALUES (100, 10);"
```

### 2. 시나리오

**A. 정상: 재고 확보 + 결제 성공 → 주문 `COMPLETED`**

```bash
curl -X POST localhost:8081/orders -H 'Content-Type: application/json' \
  -d '{"customerId": 1, "productId": 100, "quantity": 3, "unitPrice": 5000}'
```

총액 15,000원. 재고는 10 → 7로 줄고, 주문은 `COMPLETED`가 된다.

`Idempotency-Key` 헤더를 붙이면 같은 요청을 재시도해도 주문이 중복 생성되지 않는다. 같은 키로 다시 보내면 `200`과 함께 처음 만든 주문이 돌아오고, 같은 키로 다른 내용을 보내면 `409`다.

```bash
curl -X POST localhost:8081/orders -H 'Content-Type: application/json' -H 'Idempotency-Key: my-key-1' \
  -d '{"customerId": 1, "productId": 100, "quantity": 3, "unitPrice": 5000}'
```

**B. 결제 실패: 총액이 결제 한도(1,000,000원)를 넘음 → 주문 `CANCELLED`**

```bash
curl -X POST localhost:8081/orders -H 'Content-Type: application/json' \
  -d '{"customerId": 1, "productId": 100, "quantity": 2, "unitPrice": 600000}'
```

총액 1,200,000원. `PAYMENT_FAILED`가 발행되어 주문은 `CANCELLED`가 된다.
inventory-service가 이 이벤트를 받아 차감했던 재고를 되돌리고(보상) `STOCK_RELEASED`를 발행하므로, 재고는 원래 수량으로 돌아온다.

**C. 재고 부족**

```bash
curl -X POST localhost:8081/orders -H 'Content-Type: application/json' \
  -d '{"customerId": 1, "productId": 100, "quantity": 999, "unitPrice": 100}'
```

`STOCK_FAILED`가 발행되고 알림이 기록되며, 주문은 `CANCELLED`가 된다. 재고는 차감된 적이 없으므로 되돌릴 것도 없다.

### 3. 결과 확인

```bash
# 주문 상태
docker exec saga-postgres psql -U saga -d order_db \
  -c "SELECT id, status, total_amount FROM orders ORDER BY id;"
# 재고
docker exec saga-postgres psql -U saga -d inventory_db \
  -c "SELECT * FROM stock;"
# 결제
docker exec saga-postgres psql -U saga -d payment_db \
  -c "SELECT order_id, status, amount, failure_reason FROM payment ORDER BY id;"
# 알림
docker exec saga-postgres psql -U saga -d notification_db \
  -c "SELECT order_id, event_type, message FROM notification ORDER BY id;"
# outbox (published_at이 비어 있으면 아직 Kafka로 발행되지 않은 이벤트)
docker exec saga-postgres psql -U saga -d order_db \
  -c "SELECT id, event_type, aggregate_id, published_at FROM outbox_event ORDER BY id;"
# inventory-service(-d inventory_db), payment-service(-d payment_db)의 outbox도 같은 구조다.
```

Kafka UI(http://localhost:8989)의 Topics에서 `order-events`, `inventory-events`, `payment-events`의 메시지도 볼 수 있다.

### 문제가 생기면

- **주문이 `CREATED`에서 안 바뀐다**: `outbox_event`에 `published_at`이 빈 행이 쌓여 있다면 해당 서비스(order/inventory/payment)가 Kafka로 발행하지 못하고 있는 것이다(브로커 확인). 그렇지 않다면 서비스 로그를 순서대로(order → inventory → payment) 확인한다. 어느 단계 로그가 끊겼는지가 곧 이벤트가 멈춘 지점이다.
- **서비스가 DB에 연결하지 못한다**: 로컬 PostgreSQL이 5432를 이미 쓰고 있으면 compose의 postgres와 포트가 충돌한다. 로컬 PostgreSQL을 끄거나 compose의 호스트 포트를 바꾸고 각 서비스 `application.yml`의 datasource URL도 맞춘다.
- **notification-service의 재시도는 다른 서비스와 다르다**: 알림은 `@RetryableTopic`으로 실패한 메시지를 재시도 토픽(`payment-events-notification-service-retry-1000` 등, 숫자는 대기 시간 ms)으로 넘기고 원래 파티션은 계속 진행한다. 최종 실패는 `원본토픽.notification-service.DLT`로 간다. 재시도 토픽은 서비스 기동 시 만들어진다.
- **어떤 이벤트가 처리되지 않고 사라진 것 같다**: 재시도를 모두 소진했거나 재시도해도 소용없는 메시지(깨진 JSON 등)는 DLQ 토픽 `원본토픽.컨슈머그룹.DLT`(예: `inventory-events.payment-service.DLT`)로 보내진다. Kafka UI에서 확인한다. 실패 사유와 원본 위치는 메시지 헤더(`kafka_dlt-exception-message` 등)에 있다.
- **DLQ에 쌓인 메시지를 확인하고 다시 처리하고 싶다 (inventory-service)**: 목록은 `GET localhost:8082/admin/dlq`로 보고, 고친 뒤 `POST localhost:8082/admin/dlq/replay?topic=<dlqTopic>&partition=<p>&offset=<o>`로 그 메시지를 다시 처리한다. 원래 토픽에 다시 넣지 않고 이 서비스의 핸들러를 직접 호출하므로 다른 서비스에는 영향이 없고, 이미 처리한 이벤트는 멱등 처리가 건너뛴다. 다시 실패하면 `422`와 사유가 돌아온다. 인증이 없는 학습용 API다.
- **파티션이 3개인데 순서는 어떻게 지켜지나**: compose가 자동 생성 토픽을 파티션 3개로 만든다(`KAFKA_NUM_PARTITIONS`). 모든 이벤트의 메시지 키는 `orderId`라서 같은 주문의 이벤트는 항상 같은 파티션에 순서대로 쌓이고, 순서는 파티션 안에서만 보장되므로 다른 주문끼리의 순서는 보장되지 않는다(필요도 없다). 이미 만들어진 토픽은 파티션 수가 바뀌지 않으니 `docker compose down -v`로 다시 만든다. 키 → 파티션 매핑은 `PartitionKeyTest`가 확인한다.
- **인스턴스를 늘리면 어떻게 나뉘나 (스케일아웃 실험)**: 같은 서비스를 포트만 바꿔 하나 더 띄운다(예: `./gradlew :payment-service:bootRun --args='--server.port=8093'`). 둘 다 `group-id: payment-service`라서 리밸런싱이 일어나고, 3개 파티션이 2개/1개로 나뉜다. 로그의 `partitions assigned`로 확인하거나 `docker exec saga-kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group payment-service`로 CONSUMER-ID별 파티션을 본다. 인스턴스가 파티션 수(3)보다 많아지면 남는 인스턴스는 파티션을 받지 못하고 논다. 병렬도의 상한은 파티션 수다(할당 규칙은 `ConsumerGroupScaleOutTest`). 서비스마다 group-id가 달라야 각자 모든 이벤트를 받는다.
- **한 주문의 흐름을 로그로 따라가고 싶다**: 이벤트를 처리하는 동안 로그 레벨 옆 `[ ]`에 주문 ID가 찍힌다(메시지 키 = orderId를 MDC에 넣는 `CorrelationLoggingConfig`). 각 서비스 로그에서 `[42]`처럼 주문 ID로 grep하면 order → inventory → payment → notification 순서로 한 주문의 처리가 이어서 보인다. 주문 API 요청 처리 중 로그에는 비어 있다(`[]`).
- **메트릭을 보고 싶다**: 각 서비스의 `/actuator/metrics`(예: `localhost:8081/actuator/metrics`)에 메트릭 목록이 나온다. Kafka 컨슈머는 `kafka.consumer.fetch.manager.records.lag.max`, 리스너 처리 시간은 `spring.kafka.listener`, DB 커넥션은 `hikaricp.connections.active`처럼 이름을 뒤에 붙여 조회한다.
- **이미 쌓인 이벤트를 다시 처리하고 싶다**: 컨슈머 그룹의 offset을 지우거나 `docker compose down -v`로 처음부터 시작한다.

## 통합 테스트

`integration-tests` 모듈은 Testcontainers의 진짜 Kafka 하나에 네 서비스를 같은 JVM의 별도 Spring 컨텍스트로 띄워 이벤트 흐름 전체를 검증한다. DB는 H2 인메모리를 쓴다. Docker가 필요하며, 없으면 테스트는 실패하지 않고 건너뛴다.

```bash
./gradlew :integration-tests:test
```
