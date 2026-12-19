# Ticketing Platform

Plataforma de venda de ingressos baseada em **microserviços orientados a eventos**, construída para praticar o projeto, o teste, a escala e o deploy de um back end Java. O cenário escolhido é o de **alta concorrência**: muitos clientes disputando um estoque limitado de ingressos (como num flash sale), onde a regra mais importante é nunca vender mais do que existe.

> **Status:** em desenvolvimento. Os três serviços (`order-service`, `ticket-service` e `payment-service`) estão funcionando e testados, e a saga está completa, com o caminho de falha e a compensação: se o pagamento é recusado ou não responde a tempo, o pedido é cancelado e os ingressos reservados voltam ao estoque. Veja o [roadmap](#roadmap).

## Arquitetura

```mermaid
flowchart LR
    Client(["Cliente"]) -->|"POST /orders"| OS["order-service"]
    OS --> ODB[("ordersdb")]
    OS -->|"OrderCreated"| T1{{"orders.created"}}
    T1 --> TS["ticket-service"]
    TS --> TDB[("ticketsdb")]
    TS -->|"TicketsReserved"| T2{{"tickets.reserved"}}
    TS -->|"TicketsReservationFailed"| T3{{"tickets.reservation-failed"}}
    T2 --> PS["payment-service"]
    PS --> PDB[("paymentsdb")]
    PS -->|"PaymentApproved"| T4{{"payments.approved"}}
    PS -->|"PaymentDeclined"| T5{{"payments.declined"}}
    T4 --> OS
    T5 --> OS
    T5 -->|"compensação"| TS
    T3 --> OS
    TS -->|"TicketsReservationExpired"| T6{{"tickets.reservation-expired"}}
    T6 --> OS
```

| Serviço | Responsabilidade | Banco | Porta |
|---|---|---|---|
| `order-service` | Ciclo de vida do pedido (`PENDING`, `CONFIRMED`, `CANCELLED`) | `ordersdb` | 8081 |
| `ticket-service` | Catálogo de shows, estoque de ingressos, reserva atômica e devolução | `ticketsdb` | 8082 |
| `payment-service` | Pagamento do pedido (simulado), um por pedido | `paymentsdb` | 8083 |

Os serviços **não acessam o banco um do outro** nem compartilham classes: cada um é dono dos seus dados e a comunicação acontece só por eventos no Kafka, com o JSON como contrato.

### Fluxo de uma compra (saga coreografada)

1. O cliente chama `POST /orders`. O `order-service` grava o pedido como `PENDING` e o evento `OrderCreated` na mesma transação (outbox), e um relay o publica em `orders.created`.
2. O `ticket-service` tenta reservar os ingressos de forma atômica e publica `TicketsReserved` ou `TicketsReservationFailed` (`OUT_OF_STOCK` ou `SHOW_NOT_FOUND`).
3. O `payment-service` consome `TicketsReserved`, cobra o pedido e publica `PaymentApproved` ou `PaymentDeclined`.
4. O `order-service` atualiza o pedido: `PaymentApproved` leva a `CONFIRMED`; `PaymentDeclined` ou `TicketsReservationFailed` levam a `CANCELLED`.
5. **Compensação:** quando o pagamento é recusado, o `ticket-service` consome `PaymentDeclined` e devolve ao estoque os ingressos que tinha reservado para aquele pedido.
6. **Confirmação da reserva:** quando o pagamento é aprovado, o `ticket-service` marca a reserva como `CONFIRMED`, e ela deixa de poder expirar.
7. **Expiração (timeout da saga):** cada reserva tem um prazo (10 minutos, em `app.reservation.ttl-seconds`). Se o pagamento não responder a tempo, um job do `ticket-service` expira a reserva, devolve os ingressos ao estoque e publica `TicketsReservationExpired`, e o `order-service` cancela o pedido.

A API responde `202 Accepted` logo após o passo 1. O resultado final é consultado depois com `GET /orders/{id}`, o que caracteriza consistência eventual. Enquanto o pagamento não responde, o pedido segue `PENDING`, até o prazo da reserva.

### Simulação do pagamento

O meio de pagamento é simulado de forma determinística: pedidos com **mais de 4 ingressos** são recusados com o motivo `LIMIT_EXCEEDED` (como um limite de crédito). O limite é configurável em `app.payment.max-quantity`. Isso permite demonstrar o caminho de falha e a compensação sem depender de sorte.

## Stack

- Java 25 e Spring Boot 4.1
- Spring Data JPA (Hibernate) e PostgreSQL 16
- Flyway para migrations versionadas (o Hibernate apenas valida o esquema)
- Apache Kafka em modo KRaft, sem Zookeeper
- Docker e Docker Compose
- Maven (com wrapper)
- Testcontainers para testes de integração, GitHub Actions para CI e Dependabot para dependências

## Como rodar

### Pré-requisitos

- JDK 25
- Docker Desktop em execução

### 1. Subir a infraestrutura

```bash
docker compose up -d
```

Isso inicia o Kafka, cria os tópicos (e as dead letter topics `.DLT`), três bancos PostgreSQL e o Kafka UI.

| Componente | Endereço |
|---|---|
| Kafka (para aplicações na máquina) | `localhost:9092` |
| Kafka UI | http://localhost:8090 |
| PostgreSQL de pedidos | `localhost:5433` (db `ordersdb`, usuário e senha `orders`) |
| PostgreSQL de tickets | `localhost:5434` (db `ticketsdb`, usuário e senha `tickets`) |
| PostgreSQL de pagamentos | `localhost:5435` (db `paymentsdb`, usuário e senha `payments`) |

As credenciais acima são apenas de ambiente local.

### 2. Rodar os serviços

Em três terminais, um para cada serviço:

```bash
cd order-service && ./mvnw spring-boot:run
cd ticket-service && ./mvnw spring-boot:run
cd payment-service && ./mvnw spring-boot:run
```

No Windows, use `mvnw.cmd spring-boot:run`. Os serviços sobem em http://localhost:8081, :8082 e :8083, e aplicam as migrations do Flyway automaticamente.

#### Alternativa: subir os serviços também no Docker

Um comando sobe a infraestrutura e os três serviços em containers:

```bash
docker compose --profile apps up -d --build
```

A primeira execução compila as imagens e pode levar alguns minutos. Acompanhe com `docker compose logs -f order-service ticket-service payment-service` e confira com `docker compose ps`. Os serviços ficam nas mesmas portas, então **não rode os mesmos serviços pela IDE ao mesmo tempo**. Para parar tudo, use `docker compose --profile apps down`.

### 3. Ver a saga funcionando

Crie um show com 10 ingressos:

```bash
curl -X POST http://localhost:8082/shows \
  -H "Content-Type: application/json" \
  -d '{"name": "Show A", "capacity": 10}'
```

**Caminho feliz.** Faça um pedido de 2 ingressos, usando o `id` do show:

```bash
curl -X POST http://localhost:8081/orders \
  -H "Content-Type: application/json" \
  -d '{
    "userId": "0b9f3f0e-5a38-4a6c-9d5e-1a2b3c4d5e6f",
    "showId": "<id-do-show>",
    "quantity": 2
  }'
```

A resposta é `202 Accepted` com o pedido `PENDING`. Um instante depois, `GET /orders/<orderId>` mostra `CONFIRMED` e `GET /shows/<id-do-show>` mostra `available: 8`.

**Compensação.** Faça um pedido de 5 ingressos (acima do limite do pagamento). O estoque cai para 3 quando os ingressos são reservados, o pagamento é recusado, o pedido vira `CANCELLED` e o estoque **volta** ao valor anterior. `GET /payments/<orderId>` mostra o pagamento `DECLINED` com o motivo `LIMIT_EXCEEDED`.

No PowerShell, use `curl.exe` e escape as aspas do JSON, ou envie as requisições pelo Postman.

### Testes

Cada serviço tem um teste de integração com Postgres e Kafka reais em containers (o Docker precisa estar rodando):

```bash
cd order-service && ./mvnw test
cd ticket-service && ./mvnw test
cd payment-service && ./mvnw test
```

O do `ticket-service` inclui um cenário de 20 pedidos disputando 5 ingressos, que termina com exatamente 5 reservas, 15 falhas e estoque zerado, e os cenários da compensação.

### Parar e limpar

```bash
docker compose stop        # pausa os containers
docker compose down        # remove os containers e mantém os dados
docker compose down -v     # remove tudo, inclusive bancos e tópicos
```

## APIs

### order-service

| Método | Caminho | Descrição | Respostas |
|---|---|---|---|
| `POST` | `/orders` | Cria um pedido e registra `OrderCreated` no outbox | `202`, `400` |
| `GET` | `/orders/{id}` | Consulta um pedido | `200`, `404` |

Regras de validação do `POST /orders`: `userId` e `showId` são UUIDs obrigatórios, e `quantity` deve estar entre 1 e 10.

### ticket-service

| Método | Caminho | Descrição | Respostas |
|---|---|---|---|
| `POST` | `/shows` | Cria um show com capacidade e estoque inicial | `201`, `400` |
| `GET` | `/shows/{id}` | Consulta um show e o estoque disponível | `200`, `404` |

Regras de validação do `POST /shows`: `name` não pode ser vazio e `capacity` deve ser no mínimo 1.

### payment-service

| Método | Caminho | Descrição | Respostas |
|---|---|---|---|
| `GET` | `/payments/{orderId}` | Consulta o pagamento de um pedido | `200`, `404` |

## Erros da API

Os três serviços respondem erros no formato [RFC 9457](https://www.rfc-editor.org/rfc/rfc9457) (`Content-Type: application/problem+json`). Exemplo, para um `POST /orders` com `quantity` igual a 0:

```json
{
  "type": "about:blank",
  "title": "Requisição inválida",
  "status": 400,
  "detail": "Um ou mais campos são inválidos.",
  "instance": "/orders",
  "errors": [
    { "field": "quantity", "message": "deve ser no mínimo 1" }
  ]
}
```

| Situação | Status | `title` |
|---|---|---|
| Campos inválidos (validação) | 400 | Requisição inválida (com `errors`) |
| JSON malformado ou valor em formato incorreto no corpo | 400 | Requisição inválida |
| Id ou parâmetro em formato inválido (por exemplo, UUID) | 400 | Parâmetro inválido |
| Pedido, show ou pagamento inexistente | 404 | Pedido / Show / Pagamento não encontrado |
| Erro inesperado | 500 | Erro interno (com `errorId`, também registrado no log) |

## Contrato de eventos

Todos os eventos carregam `messageId` (UUID da mensagem) e `occurredAt`.

| Tópico | Evento | Publicado por | Consumido por | Chave |
|---|---|---|---|---|
| `orders.created` | `OrderCreated` | order-service | ticket-service | `showId` |
| `tickets.reserved` | `TicketsReserved` | ticket-service | payment-service | `orderId` |
| `tickets.reservation-failed` | `TicketsReservationFailed` | ticket-service | order-service | `orderId` |
| `payments.approved` | `PaymentApproved` | payment-service | order-service, ticket-service | `orderId` |
| `payments.declined` | `PaymentDeclined` | payment-service | order-service, ticket-service | `orderId` |
| `tickets.reservation-expired` | `TicketsReservationExpired` | ticket-service | order-service | `orderId` |

Campos de cada evento:

- `OrderCreated`: `messageId`, `occurredAt`, `orderId`, `userId`, `showId`, `quantity`
- `TicketsReserved`: `messageId`, `occurredAt`, `orderId`, `showId`, `quantity`
- `TicketsReservationFailed`: `messageId`, `occurredAt`, `orderId`, `showId`, `reason`
- `PaymentApproved`: `messageId`, `occurredAt`, `orderId`, `showId`, `quantity`
- `PaymentDeclined`: `messageId`, `occurredAt`, `orderId`, `showId`, `quantity`, `reason`
- `TicketsReservationExpired`: `messageId`, `occurredAt`, `orderId`, `showId`, `quantity`

## Decisões de design

- **Um banco por serviço.** Evita acoplamento ao esquema alheio e mantém cada regra num único lugar.
- **Saga coreografada, sem orquestrador.** Cada serviço reage a eventos e publica o resultado. O caminho de falha é uma compensação explícita: o pagamento recusado leva o `ticket-service` a devolver os ingressos.
- **Reserva atômica no banco.** O estoque é reduzido com um único `UPDATE ... WHERE available >= :quantity`, sem "ler, conferir e gravar" na aplicação, e uma constraint `CHECK` no banco recusa estoque negativo ou acima da capacidade.
- **Compensação idempotente e exata.** O `ticket-service` guarda uma reserva por pedido (`reservations`) e só devolve o que foi de fato reservado, uma única vez: uma recusa repetida ou para um pedido sem reserva não altera o estoque.
- **`showId` como chave de `orders.created`.** Todos os pedidos do mesmo show vão para a mesma partição e são processados em ordem. O custo é a possibilidade de uma chave quente num flash sale, tema que será medido nos testes de carga.
- **Resposta assíncrona (`202`).** O pedido é aceito de imediato e finalizado depois, sem prender o cliente à saga.
- **Outbox no `order-service`.** O pedido e o evento `OrderCreated` são gravados na mesma transação (tabela `outbox_events`), e um relay publica os eventos pendentes no Kafka, marcando-os como publicados. Assim, uma queda entre gravar e publicar não perde evento, e um Kafka fora do ar não impede o pedido de ser aceito. O relay usa `FOR UPDATE SKIP LOCKED`, então várias instâncias não publicam a mesma linha. Os eventos já publicados são removidos depois de 7 dias (`app.outbox.retention-days`), e a métrica `outbox.pending`, em `/actuator/metrics`, mostra o backlog. Os outros serviços não usam outbox: se caírem entre gravar e publicar, a reentrega da mensagem reenvia o resultado já guardado.
- **Consumers idempotentes.** O `ticket-service` grava o `messageId` e o resultado em `processed_messages` na mesma transação da reserva. O `payment-service` tem um pagamento por pedido (o `orderId` é a chave primária), então um pedido nunca é cobrado duas vezes. O `order-service` só muda o estado de um pedido `PENDING`. Em todos, uma repetição reenvia o mesmo resultado sem repetir o efeito.
- **Expiração de reservas como timeout da saga.** Cada reserva tem um prazo e passa por `RESERVED`, `CONFIRMED`, `RELEASED` ou `EXPIRED`. Toda mudança de estado trava a linha da reserva (`SELECT ... FOR UPDATE`), então uma confirmação e uma expiração concorrentes são serializadas e nunca devolvem ingressos de uma reserva já confirmada. O aviso da expiração ao `order-service` é confiável sem outbox: fica gravado na própria reserva (`EXPIRED` com `expiry_notified_at` vazio) e só é dado como feito depois que o Kafka confirma o recebimento.
- **Erros no formato RFC 9457.** Os serviços respondem erros como `application/problem+json`, com a lista de campos inválidos nos erros de validação e um `errorId` (também no log) nos erros inesperados, sem vazar detalhes internos.
- **Contrato por JSON, sem classes compartilhadas.** Cada serviço tem a sua cópia dos records de evento, e o producer não envia o nome da classe Java nos cabeçalhos.
- **Mensagens inválidas não travam o consumer.** O `ErrorHandlingDeserializer` converte a falha de desserialização em um erro tratável, e a mensagem vai para a dead letter topic em vez de ser repetida em loop.
- **Flyway no controle do esquema.** O Hibernate roda com `ddl-auto: validate`, então toda mudança de tabela passa por uma migration versionada.
- **Microserviços por objetivo de aprendizado.** Num produto real deste tamanho, um monolito modular seria uma escolha razoável. Aqui a arquitetura distribuída é intencional, para praticar Kafka, sagas, idempotência e escala independente.

## Retry e dead letter topics

Quando o processamento de uma mensagem falha, o consumer tenta de novo com backoff exponencial (1 s, 2 s, 4 s e 8 s, configurável em `app.kafka.retry.*`). Mensagens que nunca vão funcionar (JSON inválido, `quantity` inválida) não são repetidas e vão direto para a dead letter topic. As que esgotam as tentativas vão para o tópico `<tópico>.DLT` (por exemplo, `orders.created.DLT` e `payments.declined.DLT`), com o tópico de origem e o erro nos cabeçalhos. As DLTs podem ser inspecionadas no Kafka UI. Como os consumers são idempotentes, reprocessar uma mensagem da DLT, republicando-a no tópico original, é seguro.

## Limitações conhecidas

- **Pagamento aprovado depois da expiração da reserva não é estornado automaticamente.** O `ticket-service` detecta o caso (log de erro e a métrica `reservations.late.payment`), mas o fluxo de estorno ainda não existe. Há também uma janela estreita, perto do limite do prazo, em que a expiração e a aprovação podem se cruzar entre os serviços.
- O pagamento é uma simulação determinística, e a chamada ao meio de pagamento acontece dentro da transação do banco, o que seria evitado com um meio de pagamento real e lento.
- O pedido não tem um estado intermediário (como "aguardando pagamento"): fica `PENDING` até o resultado.
- O outbox do `order-service` entrega **pelo menos uma vez** (um evento pode ser publicado em duplicidade depois de uma queda, o que os consumers idempotentes toleram).
- Um evento do outbox que falhe de forma permanente (e não por indisponibilidade do Kafka) bloquearia os seguintes. A métrica `outbox.pending` permite perceber o acúmulo, mas ainda não há alerta.
- O relay do outbox consulta o banco por polling (a cada 500 ms), e não por captura de mudanças (CDC).
- Sem autenticação nem gateway.
- As mensagens que chegam à DLT precisam ser inspecionadas e reprocessadas manualmente, sem alerta nem ferramenta de replay.
- Os testes de concorrência atuais usam uma única partição, então validam a lógica, mas não a disputa real entre várias threads.

## Integração contínua

O workflow `.github/workflows/ci.yml` roda `./mvnw verify` de cada serviço em paralelo (matrix) a cada pull request e a cada push na `main`, incluindo os testes de integração com Testcontainers. O Dependabot propõe semanalmente atualizações das dependências Maven e das GitHub Actions.

## Estrutura do repositório

```
ticketing-platform/
├── docker-compose.yml     # Kafka, bancos, Kafka UI e (com o profile apps) os serviços
├── .github/               # CI (GitHub Actions) e Dependabot
├── order-service/         # Spring Boot: pedidos e outbox
├── ticket-service/        # Spring Boot: catálogo, estoque, reserva e devolução
└── payment-service/       # Spring Boot: pagamento simulado
```

Cada serviço segue a mesma organização: `src/main/java/com/ticketing/<serviço>/`, `src/main/resources/db/migration/` e um `Dockerfile`.

## Roadmap

- [x] Infraestrutura local com Docker Compose (Kafka KRaft, PostgreSQL, Kafka UI)
- [x] `order-service`, `ticket-service` e `payment-service` com testes de integração (Testcontainers)
- [x] Pipeline de CI com GitHub Actions e Dependabot
- [x] Containerização dos serviços com Docker Compose
- [x] Idempotência nos consumers
- [x] Retry com backoff e dead letter topic
- [x] Outbox pattern no `order-service`, com limpeza e métrica
- [x] Tratamento padronizado de erros da API (RFC 9457)
- [x] Pagamento e compensação da saga (devolução do estoque)
- [x] Expiração de reservas (timeout da saga)
- [ ] Observabilidade (Prometheus, Grafana e rastreamento distribuído)
- [ ] Testes de carga (Gatling ou k6) e otimização do gargalo de estoque
- [ ] Deploy na AWS (ECS com Fargate) com Terraform e autoscaling
- [ ] ADRs e documentação de resultados
