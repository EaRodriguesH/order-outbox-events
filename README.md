# Order Outbox Events

> [Versão em Português](#português) | [English Version](#english)

---

<a id="português"></a>
## Português

Serviço de pedidos em Java 21 + Spring Boot 3.5 demonstrando o padrão **Transactional Outbox** com **H2 + Flyway**, publicador com **retentativa e backoff exponencial**, estado de **fila morta (`DEAD_LETTER`)**, **recuperação após queda/reinício** (lease expiration), **múltiplas instâncias do publicador** e **consumidor idempotente**.

> **Aviso sobre o broker:** este projeto **não usa Kafka nem RabbitMQ**. O broker é uma implementação local em memória (`InMemoryEventBroker`) atrás da interface `EventBroker`, para rodar e testar 100% offline sem infraestrutura externa.

### O que o código implementa

- **Escrita atômica (Transactional Outbox)**: criar ou cancelar um pedido grava a linha em `orders` e o evento correspondente em `outbox_events` na mesma transação SQL.
- **Claim atômico e múltiplas instâncias (em processo)**: o publicador (`OutboxRelay`) seleciona lotes pendentes com lock pessimista (`PESSIMISTIC_WRITE`), marca os eventos como `PROCESSING` com `claimed_by` e `claimed_at` (lease) e commita antes de chamar o broker. Antes de publicar cada item do lote, o worker renova o lease se ainda for dono; `markPublished` e `markFailed` também conferem status e dono (`claimed_by`), impedindo que um worker atrasado sobrescreva um evento já publicado. A entrega segue semântica **at-least-once** (se um envio individual exceder `leaseDuration`, outro worker pode assumir e o consumidor idempotente evita efeito duplicado).
- **Retentativa com backoff exponencial e fila morta**: falhas ao publicar incrementam `attempt_count` e agendam `next_attempt_at` com backoff exponencial (`initialBackoff * 2^(attempt-1)` limitado por `maxBackoff`). Ao atingir `maxAttempts`, o evento vai para `DEAD_LETTER` e pode ser recolocado na fila via endpoint `/requeue`.
- **Recuperação de worker travado (simulada em processo)**: se um worker parar de responder enquanto um evento está em `PROCESSING`, outro worker do mesmo processo recupera o evento assim que `leaseDuration` expirar.
- **Consumidor idempotente**: `IdempotentOrderEventConsumer` grava `(event_id, consumer_name)` em `processed_events` na mesma transação em que cria `order_notifications`, descartando duplicatas (inclusive concorrentes) sem duplicar o efeito.
- **Memória limitada no broker em memória**: o histórico em memória mantém no máximo `outbox.broker.max-history-size` mensagens (padrão `1000`).

### Endpoints

| Método | Caminho | Descrição |
|---|---|---|
| `POST` | `/api/v1/orders` | Cria um pedido e grava `ORDER_CREATED` no outbox atomicamente |
| `GET` | `/api/v1/orders/{id}` | Consulta um pedido |
| `POST` | `/api/v1/orders/{id}/cancel` | Cancela um pedido e grava `ORDER_CANCELLED` no outbox atomicamente |
| `GET` | `/api/v1/outbox?status=PENDING&page=0&size=20` | Lista eventos do outbox (filtro por status opcional) |
| `POST` | `/api/v1/outbox/relay` | Executa manualmente um ciclo do publicador |
| `POST` | `/api/v1/outbox/{id}/requeue` | Recoloca um evento `DEAD_LETTER` em `PENDING` |
| `GET` | `/api/v1/notifications` | Lista notificações efetivamente gravadas pelo consumidor idempotente |

### Como rodar e testar

**Pré-requisitos:** Java 21. O Maven Wrapper está incluído.

**Linux / macOS:**
```bash
./mvnw -B clean verify
./mvnw spring-boot:run
```

**Windows (PowerShell 5.1+):**
```powershell
.\mvnw.cmd -B clean verify
.\mvnw.cmd spring-boot:run
```

### Exemplos rápidos (Windows PowerShell 5.1+)

```powershell
# 1. Criar um pedido
$order = Invoke-RestMethod -Method Post -Uri "http://localhost:8080/api/v1/orders" `
  -ContentType "application/json" `
  -Body '{"customerName":"Clara Silva","currency":"USD","totalCents":4990}'

# 2. Disparar o publicador manualmente (além do agendamento automático a cada 5s)
Invoke-RestMethod -Method Post -Uri "http://localhost:8080/api/v1/outbox/relay"

# 3. Conferir eventos publicados e notificações geradas pelo consumidor idempotente
Invoke-RestMethod -Uri "http://localhost:8080/api/v1/outbox?status=PUBLISHED"
Invoke-RestMethod -Uri "http://localhost:8080/api/v1/notifications"

# 4. Cancelar o pedido e disparar o publicador novamente
Invoke-RestMethod -Method Post -Uri "http://localhost:8080/api/v1/orders/$($order.id)/cancel"
Invoke-RestMethod -Method Post -Uri "http://localhost:8080/api/v1/outbox/relay"
```

### Exemplos rápidos (Linux / macOS `curl`)

```bash
curl -s -X POST http://localhost:8080/api/v1/orders \
  -H "Content-Type: application/json" \
  -d '{"customerName":"Clara Silva","currency":"USD","totalCents":4990}'

curl -s -X POST http://localhost:8080/api/v1/outbox/relay
curl -s "http://localhost:8080/api/v1/outbox?status=PUBLISHED"
curl -s http://localhost:8080/api/v1/notifications
```

### Decisões técnicas e limitações

- **Broker em memória (`InMemoryEventBroker`)**: sem Kafka, RabbitMQ ou persistência de fila fora do banco; a entrega ocorre no mesmo processo Java e os assinantes são chamados de forma síncrona.
- **Banco H2 em memória + Flyway**: facilita execução local e testes offline, mas **os dados não sobrevivem ao reinício do processo JVM** e outros processos não enxergam a mesma instância H2. A coordenação entre múltiplos publicadores e a recuperação de lease expirado são demonstradas no mesmo processo sobre o mesmo datasource; para múltiplos processos ou sobrevivência a reinício real é necessário configurar um banco relacional persistente externo.
- **Sem `SKIP LOCKED` nativo**: como o H2 não oferece `FOR UPDATE SKIP LOCKED` com a mesma semântica do PostgreSQL, o claim usa `PESSIMISTIC_WRITE` em transação curta (serializando o claim entre instâncias sem bloquear o envio ao broker).
- **Sem autenticação/autorização**: endpoints são abertos para demonstração local.

---

<a id="english"></a>
## English

Order service in Java 21 + Spring Boot 3.5 demonstrating the **Transactional Outbox** pattern with **H2 + Flyway**, a publisher with **retry and exponential backoff**, **dead-letter (`DEAD_LETTER`) state**, **crash/restart recovery** (lease expiration), **multiple publisher instances**, and an **idempotent consumer**.

> **Broker note:** this project does **not** use Kafka or RabbitMQ. The broker is an in-process, in-memory implementation (`InMemoryEventBroker`) behind the `EventBroker` interface so everything runs and tests 100% offline with zero external infrastructure.

### What the code implements

- **Atomic persistence (Transactional Outbox)**: creating or cancelling an order writes the row in `orders` and the corresponding event in `outbox_events` inside the same SQL transaction.
- **Atomic claiming & multiple publisher instances (in-process)**: `OutboxRelay` claims due batches with `PESSIMISTIC_WRITE`, marks rows as `PROCESSING` with `claimed_by` and `claimed_at` (lease), and commits before calling the broker. Before publishing each item, the worker refreshes its lease if still owner; `markPublished` and `markFailed` also verify status and owner (`claimed_by`) so a slow worker cannot corrupt an already published event. Delivery is **at-least-once** (if an individual send exceeds `leaseDuration`, another worker may reclaim it and the idempotent consumer prevents duplicate side effects).
- **Retry with exponential backoff & dead-letter**: publish failures increment `attempt_count` and schedule `next_attempt_at` using exponential backoff (`initialBackoff * 2^(attempt-1)` capped at `maxBackoff`). Reaching `maxAttempts` moves the event to `DEAD_LETTER`, which can be manually requeued via `/requeue`.
- **Stalled-worker recovery (simulated in-process)**: if a worker stops responding while an event is `PROCESSING`, another worker in the same process reclaims it once `leaseDuration` expires.
- **Idempotent consumer**: `IdempotentOrderEventConsumer` records `(event_id, consumer_name)` in `processed_events` inside the same transaction as `order_notifications`, ignoring duplicate deliveries (including concurrent ones).
- **Bounded broker history**: the in-memory broker keeps at most `outbox.broker.max-history-size` messages (default `1000`).

### Endpoints

| Method | Path | Description |
|---|---|---|
| `POST` | `/api/v1/orders` | Create an order and atomically enqueue `ORDER_CREATED` |
| `GET` | `/api/v1/orders/{id}` | Retrieve an order |
| `POST` | `/api/v1/orders/{id}/cancel` | Cancel an order and atomically enqueue `ORDER_CANCELLED` |
| `GET` | `/api/v1/outbox?status=PENDING&page=0&size=20` | List outbox events (optional status filter) |
| `POST` | `/api/v1/outbox/relay` | Manually trigger one relay cycle |
| `POST` | `/api/v1/outbox/{id}/requeue` | Requeue a `DEAD_LETTER` event back to `PENDING` |
| `GET` | `/api/v1/notifications` | List notifications created by the idempotent consumer |

### How to run and test

**Prerequisites:** Java 21. Maven Wrapper is included.

**Linux / macOS:**
```bash
./mvnw -B clean verify
./mvnw spring-boot:run
```

**Windows (PowerShell 5.1+):**
```powershell
.\mvnw.cmd -B clean verify
.\mvnw.cmd spring-boot:run
```

### Quick examples (Windows PowerShell 5.1+)

```powershell
# 1. Create an order
$order = Invoke-RestMethod -Method Post -Uri "http://localhost:8080/api/v1/orders" `
  -ContentType "application/json" `
  -Body '{"customerName":"Clara Silva","currency":"USD","totalCents":4990}'

# 2. Trigger the relay manually (in addition to the 5s scheduler)
Invoke-RestMethod -Method Post -Uri "http://localhost:8080/api/v1/outbox/relay"

# 3. Inspect published outbox events and idempotent consumer notifications
Invoke-RestMethod -Uri "http://localhost:8080/api/v1/outbox?status=PUBLISHED"
Invoke-RestMethod -Uri "http://localhost:8080/api/v1/notifications"

# 4. Cancel the order and trigger the relay again
Invoke-RestMethod -Method Post -Uri "http://localhost:8080/api/v1/orders/$($order.id)/cancel"
Invoke-RestMethod -Method Post -Uri "http://localhost:8080/api/v1/outbox/relay"
```

### Quick examples (Linux / macOS `curl`)

```bash
curl -s -X POST http://localhost:8080/api/v1/orders \
  -H "Content-Type: application/json" \
  -d '{"customerName":"Clara Silva","currency":"USD","totalCents":4990}'

curl -s -X POST http://localhost:8080/api/v1/outbox/relay
curl -s "http://localhost:8080/api/v1/outbox?status=PUBLISHED"
curl -s http://localhost:8080/api/v1/notifications
```

### Technical decisions and limitations

- **In-memory broker (`InMemoryEventBroker`)**: no Kafka, RabbitMQ, or external queue persistence; delivery happens synchronously in the same JVM process.
- **In-memory H2 + Flyway**: chosen for zero-dependency local runs and offline tests, meaning **data is lost on JVM shutdown** and separate OS processes do not share the database. Multi-publisher coordination and expired-lease recovery are demonstrated in-process against the shared datasource; multi-process deployment or crash recovery across JVM restarts requires pointing `spring.datasource.url` to an external persistent database.
- **No native `SKIP LOCKED`**: because H2 lacks PostgreSQL-style `FOR UPDATE SKIP LOCKED`, claiming uses a short `PESSIMISTIC_WRITE` transaction (serializing batch claims while keeping broker publishing outside the lock).
- **No authentication/authorization**: endpoints are open for local demonstration.
