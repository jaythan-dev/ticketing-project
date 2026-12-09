# Ticketing Platform

Plataforma de venda de ingressos baseada em **microserviços orientados a eventos**, construída para praticar o projeto, o teste, a escala e o deploy de um back end Java. O cenário escolhido é o de **alta concorrência**: muitos clientes disputando um estoque limitado de ingressos (como num flash sale), onde a regra mais importante é nunca vender mais do que existe.

> **Status:** em desenvolvimento. O `order-service` e o `ticket-service` estão funcionando e testados, e o fluxo da saga está fechado: o pedido termina `CONFIRMED` (reserva feita) ou `CANCELLED` (sem estoque ou show inexistente). Veja o [roadmap](#roadmap).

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
    T2 --> OS
    T3 --> OS
```

| Serviço | Responsabilidade | Banco | Porta |
|---|---|---|---|
| `order-service` | Ciclo de vida do pedido (`PENDING`, `CONFIRMED`, `CANCELLED`) | `ordersdb` | 8081 |
| `ticket-service` | Catálogo de shows e estoque de ingressos; reserva atômica | `ticketsdb` | 8082 |

Os serviços **não acessam o banco um do outro** nem compartilham classes: cada um é dono dos seus dados e a comunicação acontece só por eventos no Kafka, com o JSON como contrato.

### Fluxo de uma compra

1. O cliente chama `POST /orders`.
2. O `order-service` grava o pedido como `PENDING` e publica `OrderCreated` em `orders.created`.
3. O `ticket-service` consome o evento e tenta reservar os ingressos de forma atômica. Publica `TicketsReserved` ou `TicketsReservationFailed` (motivo `OUT_OF_STOCK` ou `SHOW_NOT_FOUND`).
4. O `order-service` consome a resposta e atualiza o pedido para `CONFIRMED` ou `CANCELLED`.

A API responde `202 Accepted` logo após o passo 2. O resultado final é consultado depois com `GET /orders/{id}`, o que caracteriza consistência eventual.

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

Isso inicia o Kafka, cria os tópicos (`orders.created`, `tickets.reserved`, `tickets.reservation-failed`), dois bancos PostgreSQL e o Kafka UI.

| Componente | Endereço |
|---|---|
| Kafka (para aplicações na máquina) | `localhost:9092` |
| Kafka UI | http://localhost:8090 |
| PostgreSQL de pedidos | `localhost:5433` (db `ordersdb`, usuário e senha `orders`) |
| PostgreSQL de tickets | `localhost:5434` (db `ticketsdb`, usuário e senha `tickets`) |

As credenciais acima são apenas de ambiente local.

### 2. Rodar os serviços

Em dois terminais, um para cada serviço:

```bash
cd order-service
./mvnw spring-boot:run
```

```bash
cd ticket-service
./mvnw spring-boot:run
```

No Windows, use `mvnw.cmd spring-boot:run`. O `order-service` sobe em http://localhost:8081 e o `ticket-service` em http://localhost:8082. Ambos aplicam as migrations do Flyway automaticamente.

#### Alternativa: subir os serviços também no Docker

Um comando sobe a infraestrutura e os dois serviços em containers:

```bash
docker compose --profile apps up -d --build
```

A primeira execução compila as imagens e pode levar alguns minutos. Acompanhe com `docker compose logs -f order-service ticket-service` e confira com `docker compose ps`. Os serviços ficam nas mesmas portas (8081 e 8082), então **não rode os mesmos serviços pela IDE ao mesmo tempo**. Para parar tudo, use `docker compose --profile apps down`.

### 3. Criar um show e fazer um pedido

Crie um show com 10 ingressos:

```bash
curl -X POST http://localhost:8082/shows \
  -H "Content-Type: application/json" \
  -d '{"name": "Show A", "capacity": 10}'
```

Use o `id` devolvido como `showId` para criar um pedido:

```bash
curl -X POST http://localhost:8081/orders \
  -H "Content-Type: application/json" \
  -d '{
    "userId": "0b9f3f0e-5a38-4a6c-9d5e-1a2b3c4d5e6f",
    "showId": "<id-do-show>",
    "quantity": 2
  }'
```

No PowerShell, use `curl.exe` e escape as aspas do JSON, ou envie as requisições pelo Postman.

A resposta do pedido é `202 Accepted` com status `PENDING`. Em seguida:

- `GET http://localhost:8082/shows/<id-do-show>` deve mostrar `available: 8`.
- No Kafka UI, os tópicos `orders.created` e `tickets.reserved` devem ter uma mensagem cada, com o `showId` e o `orderId` como chaves.

Um pedido maior que o estoque restante gera uma mensagem em `tickets.reservation-failed`.

### Testes

Cada serviço tem um teste de integração com Postgres e Kafka reais em containers (Docker precisa estar rodando):

```bash
cd order-service && ./mvnw test
cd ticket-service && ./mvnw test
```

O do `ticket-service` inclui um cenário de 20 pedidos disputando 5 ingressos, que termina com exatamente 5 reservas, 15 falhas e estoque zerado.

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
| `POST` | `/orders` | Cria um pedido e publica `OrderCreated` | `202`, `400` |
| `GET` | `/orders/{id}` | Consulta um pedido | `200`, `404` |

Regras de validação do `POST /orders`: `userId` e `showId` são UUIDs obrigatórios, e `quantity` deve estar entre 1 e 10.

### ticket-service

| Método | Caminho | Descrição | Respostas |
|---|---|---|---|
| `POST` | `/shows` | Cria um show com capacidade e estoque inicial | `201`, `400` |
| `GET` | `/shows/{id}` | Consulta um show e o estoque disponível | `200`, `404` |

Regras de validação do `POST /shows`: `name` não pode ser vazio e `capacity` deve ser no mínimo 1.

## Erros da API

Os dois serviços respondem erros no formato [RFC 9457](https://www.rfc-editor.org/rfc/rfc9457) (`Content-Type: application/problem+json`). Exemplo, para um `POST /orders` com `quantity` igual a 0:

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
| Pedido ou show inexistente | 404 | Pedido não encontrado / Show não encontrado |
| Erro inesperado | 500 | Erro interno (com `errorId`, também registrado no log) |

## Contrato de eventos

Todos os eventos carregam `messageId` (UUID da mensagem, usado para a idempotência do `ticket-service`) e `occurredAt`.

| Tópico | Evento | Publicado por | Consumido por | Chave |
|---|---|---|---|---|
| `orders.created` | `OrderCreated` | order-service | ticket-service | `showId` |
| `tickets.reserved` | `TicketsReserved` | ticket-service | order-service | `orderId` |
| `tickets.reservation-failed` | `TicketsReservationFailed` | ticket-service | order-service | `orderId` |

Campos de cada evento:

- `OrderCreated`: `messageId`, `occurredAt`, `orderId`, `userId`, `showId`, `quantity`
- `TicketsReserved`: `messageId`, `occurredAt`, `orderId`, `showId`, `quantity`
- `TicketsReservationFailed`: `messageId`, `occurredAt`, `orderId`, `showId`, `reason`

## Decisões de design

- **Um banco por serviço.** Evita acoplamento ao esquema alheio e mantém a regra de estoque num único lugar.
- **Reserva atômica no banco.** O estoque é reduzido com um único `UPDATE ... WHERE available >= :quantity`, sem "ler, conferir e gravar" na aplicação, e uma constraint `CHECK` no banco recusa estoque negativo mesmo se houver um bug no código.
- **`showId` como chave de `orders.created`.** Todos os pedidos do mesmo show vão para a mesma partição e são processados em ordem. O custo é a possibilidade de uma chave quente num flash sale, tema que será medido nos testes de carga.
- **Resposta assíncrona (`202`).** O pedido é aceito de imediato e confirmado depois, sem prender o cliente à reserva de estoque.
- **Outbox no `order-service`.** O pedido e o evento `OrderCreated` são gravados na mesma transação (tabela `outbox_events`), e um relay publica os eventos pendentes no Kafka, marcando-os como publicados. Assim, uma queda entre gravar e publicar não perde evento, e um Kafka fora do ar não impede o pedido de ser aceito (o evento sai quando ele volta). O relay usa `FOR UPDATE SKIP LOCKED`, então várias instâncias não publicam a mesma linha. Os eventos já publicados são removidos depois de 7 dias (`app.outbox.retention-days`), e a métrica `outbox.pending`, em `/actuator/metrics`, mostra o backlog. O `ticket-service` não precisa de outbox: se cair entre gravar a reserva e publicar a resposta, a reentrega da mensagem reenvia a resposta guardada.
- **Consumer idempotente por `messageId`.** O `ticket-service` grava o `messageId` e o resultado em `processed_messages` na mesma transação da reserva. Se a mesma mensagem chegar de novo, o estoque não muda e a mesma resposta é reenviada, o que também cobre uma queda entre gravar a reserva e publicar a resposta. No `order-service`, só um pedido `PENDING` muda de estado, então respostas repetidas são inofensivas.
- **Erros no formato RFC 9457.** Os dois serviços respondem erros como `application/problem+json`, com a lista de campos inválidos nos erros de validação e um `errorId` (também no log) nos erros inesperados, sem vazar detalhes internos.
- **Contrato por JSON, sem classes compartilhadas.** Cada serviço tem a sua cópia dos records de evento, e o producer não envia o nome da classe Java nos cabeçalhos.
- **Mensagens inválidas não travam o consumer.** O `ErrorHandlingDeserializer` converte a falha de desserialização em um erro tratável, e a mensagem vai para a dead letter topic em vez de ser repetida em loop.
- **Flyway no controle do esquema.** O Hibernate roda com `ddl-auto: validate`, então toda mudança de tabela passa por uma migration versionada.
- **Microserviços por objetivo de aprendizado.** Num produto real deste tamanho, um monolito modular seria uma escolha razoável. Aqui a arquitetura distribuída é intencional, para praticar Kafka, sagas, idempotência e escala independente.

## Retry e dead letter topics

Quando o processamento de uma mensagem falha, o consumer tenta de novo com backoff exponencial (1 s, 2 s, 4 s e 8 s, configurável em `app.kafka.retry.*`). Mensagens que nunca vão funcionar (JSON inválido, `quantity` inválida) não são repetidas e vão direto para a dead letter topic. As que esgotam as tentativas vão para o tópico `<tópico>.DLT` (`orders.created.DLT`, `tickets.reserved.DLT`, `tickets.reservation-failed.DLT`), com o tópico de origem e o erro nos cabeçalhos. As DLTs podem ser inspecionadas no Kafka UI. Como os consumers são idempotentes, reprocessar uma mensagem da DLT, republicando-a no tópico original, é seguro.

## Limitações conhecidas

- O outbox do `order-service` entrega **pelo menos uma vez** (um evento pode ser publicado em duplicidade depois de uma queda, o que os consumers idempotentes toleram).
- Um evento do outbox que falhe de forma permanente (e não por indisponibilidade do Kafka) bloquearia os seguintes. A métrica `outbox.pending` permite perceber o acúmulo, mas ainda não há alerta.
- O relay do outbox consulta o banco por polling (a cada 500 ms), e não por captura de mudanças (CDC).
- Sem liberação de estoque quando um pedido é cancelado (compensação da saga).
- Sem autenticação nem gateway.
- As mensagens que chegam à DLT precisam ser inspecionadas e reprocessadas manualmente, sem alerta nem ferramenta de replay.
- Os testes de concorrência atuais usam uma única partição, então validam a lógica, mas não a disputa real entre várias threads.

## Integração contínua

O workflow `.github/workflows/ci.yml` roda `./mvnw verify` de cada serviço em paralelo (matrix) a cada pull request e a cada push na `main`, incluindo os testes de integração com Testcontainers. O Dependabot propõe semanalmente atualizações das dependências Maven e das GitHub Actions.

## Estrutura do repositório

```
ticketing-platform/
├── docker-compose.yml     # Kafka, bancos e Kafka UI
├── .github/               # CI (GitHub Actions) e Dependabot
├── order-service/         # Spring Boot: pedidos
│   └── src/main/
│       ├── java/com/ticketing/order/
│       └── resources/db/migration/
└── ticket-service/        # Spring Boot: catálogo e estoque de ingressos
    └── src/main/
        ├── java/com/ticketing/ticket/
        └── resources/db/migration/
```

## Roadmap

- [x] Infraestrutura local com Docker Compose (Kafka KRaft, dois PostgreSQL, Kafka UI)
- [x] `order-service`: `POST /orders` e `GET /orders/{id}` publicando `OrderCreated`
- [x] Teste de integração do `order-service` com Testcontainers
- [x] Pipeline de CI com GitHub Actions e Dependabot
- [x] `ticket-service`: catálogo, reserva atômica de estoque e teste de integração
- [x] Consumers no `order-service` (`CONFIRMED` e `CANCELLED`) e teste do fluxo completo
- [x] Containerização dos serviços com Docker Compose
- [x] Idempotência no `ticket-service` (`messageId`) e no `order-service` (só `PENDING` muda de estado)
- [x] Retry com backoff e dead letter topic
- [x] Outbox pattern no `order-service`
- [x] Tratamento padronizado de erros da API (RFC 9457)
- [ ] Pagamento e compensação da saga (liberação de estoque)
- [ ] Observabilidade (Prometheus e Grafana)
- [ ] Testes de carga (Gatling ou k6) e otimização do gargalo de estoque
- [ ] Deploy na AWS (ECS com Fargate) com Terraform e autoscaling
- [ ] ADRs e documentação de resultados
