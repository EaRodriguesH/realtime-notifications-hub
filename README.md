# realtime-notifications-hub

> **PT-BR** | [English](#english)

Hub de **notificações em tempo real** em **Java 21 + Spring Boot 3.5 + Redis Pub/Sub + PostgreSQL/Flyway**, com entrega via **SSE** e **WebSocket**, fan-out por tópico, retomada sem perda de eventos na reconexão (`Last-Event-ID`), semântica *at-least-once* com deduplicação no cliente (`ClientDeduplicator`), backpressure com buffer limitado por conexão (`BoundedSubscriberBuffer`) e persistência de eventos não entregues.

## Arquitetura (Multi-módulo Maven)

| Módulo | Responsabilidade |
|---|---|
| `notifications-core` | Modelo `NotificationEvent`, buffer limitado por conexão (`BoundedSubscriberBuffer`) com políticas `DROP_OLDEST` e `DISCONNECT_SLOW_CONSUMER`, deduplicador LRU de cliente (`ClientDeduplicator`) e abstração `TopicBus` (implementação `InMemory` para testes offline). |
| `notifications-api` | API Spring Boot 3.5 + SSE (`SseSubscriptionManager`) + WebSocket (`NotificationWebSocketHandler`) + `RedisTopicBus` (modo `redis` para múltiplas instâncias via Docker Compose) + JPA/Flyway para persistência de eventos, cursores de assinatura, ACKs e idempotência de publicação. |

## Decisões técnicas de destaque

1. **Retomada sem lacunas (`Last-Event-ID`)**: ao abrir um stream SSE ou WebSocket, o servidor **se inscreve no `TopicBus` primeiro** (bufferizando eventos ao vivo) e só depois consulta o replay no banco (`id > lastEventId`). Assim nenhum evento publicado durante a reconexão se perde entre o banco e o stream ao vivo.
2. **At-least-once + deduplicação no cliente**: como replay + buffer ao vivo podem sobrepor um evento na fronteira da reconexão, todo evento carrega `eventId` único e `sequenceId` monotônico. O consumidor usa `ClientDeduplicator` (LRU limitado) para garantir processamento idempotente e confirma leitura via `POST /api/v1/events/{eventId}/ack` ou frame WebSocket `{"action":"ack","eventId":"..."}`.
3. **Backpressure explícito por conexão**: clientes lentos nunca derrubam o servidor por OOM. Cada conexão tem um `BoundedSubscriberBuffer` com capacidade configurável (`max-buffer-size`). A política padrão é **`DISCONNECT_SLOW_CONSUMER`**, preservando a garantia *at-least-once* (o cliente lento é desconectado e reconecta usando `Last-Event-ID` para receber tudo o que perdeu do PostgreSQL). A política `DROP_OLDEST` é opt-in por query param para cenários que priorizam frescor *best-effort* em vez de *at-least-once*.
4. **Publicação persistida antes do fan-out**: `NotificationHubService.publish()` só publica no `TopicBus` após o `COMMIT` no banco, garantindo que qualquer cliente que reconecte encontre o evento persistido. Suporta `Idempotency-Key` com hash SHA-256 (`409 Conflict` em colisão de payload).
5. **Fan-out local ou distribuído com Redis Pub/Sub**: testes rodam 100% offline com `notifications.bus.mode=memory` + H2 modo PostgreSQL; no `docker-compose.yml` sobe com PostgreSQL 16 + Redis 7 (`notifications.bus.mode=redis`).

## Como rodar localmente

### 1. Build e testes (100% offline, JDK 21)

```powershell
.\mvnw.cmd clean verify
```

```bash
./mvnw clean verify
```

### 2. Subir a API (H2 + bus em memória)

Em um clone novo, instale primeiro o módulo `notifications-core` no repositório local do Maven:

```powershell
.\mvnw.cmd install -DskipTests
.\mvnw.cmd -pl notifications-api spring-boot:run
```

```bash
./mvnw install -DskipTests
./mvnw -pl notifications-api spring-boot:run
```

Ou com **PostgreSQL 16 + Redis 7 via Docker Compose**:

```powershell
docker compose up --build
```

Swagger UI disponível em `http://localhost:8080/swagger-ui.html` (ou `:8088` no Docker Compose).

### 3. Exemplo ponta a ponta (PowerShell 5.1)

```powershell
# Publicar um evento no tópico "orders" com Idempotency-Key
$body = @{ type = "ORDER_PAID"; payload = @{ orderId = "ORD-101"; amountCents = 4900 } } | ConvertTo-Json -Depth 5
Invoke-RestMethod -Method Post -Uri "http://localhost:8080/api/v1/topics/orders/events" `
  -ContentType "application/json" -Headers @{ "Idempotency-Key" = "ord-101-paid" } -Body $body

# Consultar eventos não entregues de um assinante
Invoke-RestMethod -Method Get -Uri "http://localhost:8080/api/v1/subscribers/mobile-1/undelivered?topic=orders"

# Abrir stream SSE retomando a partir do evento 0 (curl)
curl.exe -N -H "Last-Event-ID: 0" "http://localhost:8080/api/v1/topics/orders/stream"
```

## Limitações conhecidas

- **Autenticação/autorização de tópicos**: o foco do projeto é streaming, retomada, backpressure e concorrência; em produção, tópicos e `subscriberId` devem ser validados a partir de token JWT.
- **Ordenação cross-node**: o `sequenceId` vem da sequência `BIGSERIAL` do PostgreSQL (estritamente crescente por commit); em cenários de altíssima taxa de escrita, dois commits concorrentes podem aparecer no stream ao vivo fora da ordem numérica de `id` — o cliente deve usar `eventId` para deduplicação e `max(sequenceId)` para retomar.

---

<a id="english"></a>
## English

Real-time **Notifications Hub** built with **Java 21 + Spring Boot 3.5 + Redis Pub/Sub + PostgreSQL/Flyway**, supporting **SSE** and **WebSocket** topic fan-out, gapless `Last-Event-ID` reconnection resume, *at-least-once* delivery with client-side LRU deduplication, bounded per-connection backpressure (`DROP_OLDEST` / `DISCONNECT_SLOW_CONSUMER`), and undelivered event persistence.

### Run locally

```bash
./mvnw clean verify
./mvnw install -DskipTests
./mvnw -pl notifications-api spring-boot:run
```

Or with Docker Compose (PostgreSQL 16 + Redis 7 + API on `:8088`):

```bash
docker compose up --build
```
