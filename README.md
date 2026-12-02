# BuildingBlocks.Messaging

Padroniza a configuração, a produção e o consumo de mensagens com **RabbitMQ** e **Kafka**, incluindo **Avro com Schema Registry**.

O que o pacote entrega:

- uma API única para publicar (`IMessageProducer`) e consumir (`IMessageHandler<T>`), seja qual for o broker;
- configuração via `appsettings.json`, com validação na inicialização;
- criação automática de exchanges, filas, DLQs e tópicos;
- retry com backoff e dead-letter com os dados do erro;
- headers padronizados e tracing distribuído (W3C/OpenTelemetry).

## Sumário

1. [Pacotes](#pacotes)
2. [Início rápido](#início-rápido)
3. [Configuração](#configuração)
   - [appsettings.json completo](#appsettingsjson-completo) · [Messaging (geral)](#messaging-geral) · [RabbitMq](#rabbitmq) · [Kafka](#kafka) · [Via código](#via-código)
4. [Registro](#registro)
5. [RabbitMQ: producers](#rabbitmq-producers)
   - [Produce](#produce) · [ToExchange](#toexchange) · [ToQueue](#toqueue) · [WithRoutingKey](#withroutingkey)
6. [RabbitMQ: consumers](#rabbitmq-consumers)
   - [Consume](#consume) · [Bind](#bind) · [WithoutBinding](#withoutbinding) · [Prefetch](#prefetch) · [QueueType](#queuetype) · [QueueArgument](#queueargument) · [DeclareExchange](#declareexchange) · [Topologia criada](#topologia-criada)
7. [Kafka: tópicos](#kafka-tópicos)
   - [Topic](#topic) · [Partitions e ReplicationFactor](#partitions-e-replicationfactor) · [Retention](#retention) · [Compacted](#compacted) · [Config](#config)
8. [Kafka: producers](#kafka-producers)
   - [Produce](#produce-1) · [ToTopic](#totopic) · [UseAvro](#useavro)
9. [Kafka: consumers](#kafka-consumers)
   - [Consume](#consume-1) · [GroupId](#groupid) · [StartFrom](#startfrom) · [UseAvro](#useavro-1)
10. [Avro e Schema Registry](#avro-e-schema-registry)
11. [Opções comuns](#opções-comuns)
    - [WithKey](#withkey) · [Retry](#retry) · [NoRetry](#noretry) · [DoNotRetryOn](#donotretryon) · [DeadLetter](#deadletter) · [Concurrency](#concurrency) · [UseSerializer](#useserializer)
12. [IMessageProducer](#imessageproducer)
    - [PublishAsync](#publishasync) · [PublishOptions](#publishoptions) · [PublishBatchAsync](#publishbatchasync)
13. [IMessageHandler](#imessagehandler)
    - [MessageContext](#messagecontext)
14. [Retry e dead-letter](#retry-e-dead-letter)
15. [Headers padronizados](#headers-padronizados)
16. [Tracing e correlation id](#tracing-e-correlation-id)
17. [Serialização customizada](#serialização-customizada)
18. [Testes](#testes)
19. [Troubleshooting](#troubleshooting)

---

## Pacotes

| Pacote | Quando instalar |
|---|---|
| `BuildingBlocks.Messaging.RabbitMq` | O serviço usa RabbitMQ. |
| `BuildingBlocks.Messaging.Kafka` | O serviço usa Kafka (inclui Avro). |
| `BuildingBlocks.Messaging` | É o core; já vem como dependência dos dois acima. |

```bash
dotnet add package BuildingBlocks.Messaging.RabbitMq
dotnet add package BuildingBlocks.Messaging.Kafka
```

O pacote requer .NET 10. Os dois transportes podem ser usados juntos no mesmo serviço.

## Início rápido

**1. appsettings.json**

```json
{
  "Messaging": {
    "ServiceName": "orders-api",
    "RabbitMq": { "Host": "localhost" }
  }
}
```

**2. Contrato e handler**

```csharp
public sealed record OrderCreated(Guid OrderId, decimal Total);

public sealed class OrderCreatedHandler(ILogger<OrderCreatedHandler> logger) : IMessageHandler<OrderCreated>
{
    public Task HandleAsync(MessageContext<OrderCreated> context, CancellationToken ct)
    {
        logger.LogInformation("Pedido {Id} recebido", context.Message.OrderId);
        return Task.CompletedTask;
    }
}
```

**3. Registro**

```csharp
builder.Services.AddMessaging(builder.Configuration.GetSection("Messaging"), messaging =>
{
    messaging.UseRabbitMq(rabbit =>
    {
        rabbit.Produce<OrderCreated>();
        rabbit.Consume<OrderCreated, OrderCreatedHandler>("billing.order-created");
    });
});
```

**4. Publicação**

```csharp
await producer.PublishAsync(new OrderCreated(order.Id, order.Total), ct);
```

A exchange `order-created`, a fila `billing.order-created` e a DLQ `billing.order-created.dlq` são criadas automaticamente na inicialização.

Namespaces usados:

| Namespace | Conteúdo |
|---|---|
| `BuildingBlocks.Messaging` | `IMessageProducer`, `IMessageHandler<T>`, `MessageContext<T>`, `PublishOptions`, `MessageHeaders` |
| `BuildingBlocks.Messaging.RabbitMq` | `RabbitMqQueueType`, `RabbitMqSettings` |
| `BuildingBlocks.Messaging.Kafka` | `KafkaSettings` |
| `BuildingBlocks.Messaging.Serialization` | `IMessageSerializer`, `JsonMessageSerializer` |
| `BuildingBlocks.Messaging.Diagnostics` | `MessagingTelemetry` |
| `Confluent.Kafka` | `AutoOffsetReset` (usado em `StartFrom`) |

As extensões de registro (`AddMessaging`, `UseRabbitMq`, `UseKafka`) ficam em `Microsoft.Extensions.DependencyInjection` e não precisam de `using`.

---

## Configuração

### appsettings.json completo

Todas as chaves são opcionais; os valores abaixo são exemplos.

```json
{
  "Messaging": {
    "ServiceName": "orders-api",
    "Retry": {
      "MaxRetries": 3,
      "Delay": "00:00:01",
      "ExponentialBackoff": true,
      "MaxDelay": "00:00:30"
    },
    "RabbitMq": {
      "ConnectionString": "amqp://user:pass@rabbitmq:5672/vhost",
      "Host": "localhost",
      "Port": 5672,
      "VirtualHost": "/",
      "Username": "guest",
      "Password": "guest",
      "UseSsl": false,
      "ClientName": "orders-api",
      "PrefetchCount": 16,
      "ConsumerConcurrency": 1,
      "AutoDeclareTopology": true,
      "QueueType": "Quorum",
      "ExchangeType": "topic",
      "PublisherChannelPoolSize": 8,
      "ConnectRetries": 5,
      "ConnectRetryDelay": "00:00:03"
    },
    "Kafka": {
      "BootstrapServers": "kafka-1:9092,kafka-2:9092",
      "ClientId": "orders-api",
      "SecurityProtocol": "SaslSsl",
      "SaslMechanism": "ScramSha512",
      "SaslUsername": "orders",
      "SaslPassword": "secret",
      "SslCaLocation": "/certs/ca.pem",
      "AutoCreateTopics": true,
      "TopicDefaults": { "Partitions": 6, "ReplicationFactor": 3 },
      "Producer": {
        "Acks": "All",
        "EnableIdempotence": true,
        "LingerMs": 5,
        "CompressionType": "Lz4",
        "MessageTimeoutMs": 30000
      },
      "Consumer": {
        "GroupId": "orders-api",
        "AutoOffsetReset": "Earliest",
        "Concurrency": 1,
        "SessionTimeoutMs": 45000,
        "MaxPollIntervalMs": 300000
      },
      "SchemaRegistry": {
        "Url": "http://schema-registry:8081",
        "BasicAuthUserInfo": "user:pass",
        "AutoRegisterSchemas": true,
        "UseLatestVersion": false,
        "SubjectNameStrategy": "Topic"
      },
      "Properties": {
        "socket.keepalive.enable": "true"
      }
    }
  }
}
```

### Messaging (geral)

| Chave | Padrão | Descrição |
|---|---|---|
| `ServiceName` | nome do assembly | Vai no header `producer` e é o consumer group padrão do Kafka. |
| `Retry:MaxRetries` | 3 | Novas tentativas após a falha; `0` desliga o retry. |
| `Retry:Delay` | 1s | Atraso antes da primeira nova tentativa. |
| `Retry:ExponentialBackoff` | `true` | Dobra o atraso a cada tentativa (1s, 2s, 4s...). |
| `Retry:MaxDelay` | 30s | Atraso máximo entre tentativas. |

### RabbitMq

| Chave | Padrão | Descrição |
|---|---|---|
| `ConnectionString` | — | `amqp://` ou `amqps://`. Quando informada, substitui Host, Port, VirtualHost, Username, Password e UseSsl. |
| `Host` / `Port` | `localhost` / 5672 | Endereço do broker. |
| `VirtualHost` | `/` | Virtual host. |
| `Username` / `Password` | `guest` / `guest` | Credenciais. |
| `UseSsl` | `false` | TLS (use a porta 5671). |
| `ClientName` | `ServiceName` | Nome da conexão no painel do RabbitMQ. |
| `PrefetchCount` | 16 | Mensagens entregues ao consumer antes do ack. |
| `ConsumerConcurrency` | 1 | Mensagens processadas em paralelo por fila. |
| `AutoDeclareTopology` | `true` | Declara exchanges, filas, DLQs e bindings na inicialização. |
| `QueueType` | `Quorum` | `Quorum` ou `Classic`. |
| `ExchangeType` | `topic` | Tipo padrão das exchanges: `topic`, `direct`, `fanout` ou `headers`. |
| `PublisherChannelPoolSize` | 8 | Canais usados para publicar em paralelo. |
| `ConnectRetries` / `ConnectRetryDelay` | 5 / 3s | Tentativas de conexão na inicialização. |

### Kafka

| Chave | Padrão | Descrição |
|---|---|---|
| `BootstrapServers` | `localhost:9092` | Brokers, separados por vírgula. |
| `ClientId` | `ServiceName` | Identificação do client. |
| `SecurityProtocol` | — | `Plaintext`, `Ssl`, `SaslPlaintext` ou `SaslSsl`. |
| `SaslMechanism` | — | `Plain`, `ScramSha256`, `ScramSha512` ou `OAuthBearer`. |
| `SaslUsername` / `SaslPassword` | — | Credenciais SASL. |
| `SslCaLocation` | — | Certificado CA. |
| `AutoCreateTopics` | `true` | Cria os tópicos usados e os `.dlt` na inicialização. |
| `TopicDefaults:Partitions` | -1 (padrão do broker) | Partições dos tópicos criados automaticamente. |
| `TopicDefaults:ReplicationFactor` | -1 (padrão do broker) | Fator de replicação dos tópicos criados automaticamente. |
| `Producer:Acks` | `All` | Confirmação exigida: `All`, `Leader` ou `None`. |
| `Producer:EnableIdempotence` | `true` | Evita duplicatas causadas por retries do client. |
| `Producer:LingerMs` | — | Espera para agrupar mensagens em lote. |
| `Producer:CompressionType` | — | `Gzip`, `Snappy`, `Lz4` ou `Zstd`. |
| `Producer:MessageTimeoutMs` | — | Tempo máximo de entrega de uma mensagem. |
| `Consumer:GroupId` | `ServiceName` | Consumer group padrão. |
| `Consumer:AutoOffsetReset` | `Earliest` | Onde começar quando o grupo ainda não tem offset: `Earliest` ou `Latest`. |
| `Consumer:Concurrency` | 1 | Consumers em paralelo por tópico. |
| `Consumer:SessionTimeoutMs` | — | Timeout de sessão. |
| `Consumer:MaxPollIntervalMs` | — | Tempo máximo entre polls; aumente se o handler for lento. |
| `SchemaRegistry:Url` | — | Obrigatória com `UseAvro()`. |
| `SchemaRegistry:BasicAuthUserInfo` | — | Credenciais no formato `user:pass`. |
| `SchemaRegistry:AutoRegisterSchemas` | `true` | Registra o schema ao produzir. Em produção costuma ser `false`. |
| `SchemaRegistry:UseLatestVersion` | `false` | Usa a última versão registrada; exige `AutoRegisterSchemas: false`. |
| `SchemaRegistry:SubjectNameStrategy` | `Topic` | `Topic` (`{topico}-value`), `Record` ou `TopicRecord`. |
| `Properties:<chave>` | — | Qualquer propriedade do librdkafka. |

### Via código

Os valores definidos em código são aplicados depois do appsettings.

```csharp
messaging.UseRabbitMq(rabbit => rabbit.Configure(s => s.PrefetchCount = 50));
messaging.UseKafka(kafka => kafka.Configure(s => s.Consumer.Concurrency = 3));
messaging.ConfigureJson(json => json.Converters.Add(new JsonStringEnumConverter()));
```

---

## Registro

```csharp
// Lendo a seção do appsettings
builder.Services.AddMessaging(builder.Configuration.GetSection("Messaging"), messaging =>
{
    messaging.UseRabbitMq(rabbit => { /* producers e consumers */ });
    messaging.UseKafka(kafka => { /* tópicos, producers e consumers */ });
});

// Só por código
builder.Services.AddMessaging(messaging => messaging.UseRabbitMq(r => r.Configure(s => s.Host = "rabbit")));
```

Cada tipo de mensagem pode ter **um único producer**, em um dos transportes.

---

## RabbitMQ: producers

### Produce

Sem configuração, publica na exchange com o nome do tipo em kebab-case:

```csharp
rabbit.Produce<OrderCreated>();   // exchange "order-created"
```

### ToExchange

Publica numa exchange (eventos / pub-sub):

```csharp
rabbit.Produce<OrderCreated>(p => p.ToExchange("orders.events"));
rabbit.Produce<OrderCreated>(p => p.ToExchange("orders.events", exchangeType: "direct"));
```

### ToQueue

Envia direto para uma fila (comandos ponto a ponto). A fila precisa existir; quem a declara é o consumer.

```csharp
rabbit.Produce<ChargeOrder>(p => p.ToQueue("payments.charge-order"));
```

### WithRoutingKey

Routing key fixa:

```csharp
rabbit.Produce<OrderCreated>(p => p.ToExchange("orders.events").WithRoutingKey("order.created"));
```

Para uma routing key por mensagem, use [WithKey](#withkey): `p.WithKey(o => $"order.{o.Status}")`.

---

## RabbitMQ: consumers

### Consume

```csharp
rabbit.Consume<OrderCreated, OrderCreatedHandler>("billing.order-created");
```

Sem `Bind`, a fila é ligada à exchange padrão do tipo (`order-created`) com routing key `#`. O handler é registrado automaticamente como `Scoped`.

### Bind

Pode ser chamado várias vezes:

```csharp
rabbit.Consume<OrderCreated, OrderCreatedHandler>("billing.orders", c => c
    .Bind("orders.events", "order.created")
    .Bind("orders.events", "order.updated"));
```

### WithoutBinding

A fila só recebe o que for enviado direto para ela, com `ToQueue`:

```csharp
rabbit.Consume<ChargeOrder, ChargeOrderHandler>("payments.charge-order", c => c.WithoutBinding());
```

### Prefetch

```csharp
rabbit.Consume<OrderCreated, OrderCreatedHandler>("billing.orders", c => c.Prefetch(50));
```

### QueueType

```csharp
rabbit.Consume<OrderCreated, OrderCreatedHandler>("billing.orders", c => c.QueueType(RabbitMqQueueType.Classic));
```

### QueueArgument

Qualquer argumento de fila:

```csharp
rabbit.Consume<OrderCreated, OrderCreatedHandler>("billing.orders", c => c
    .QueueArgument("x-message-ttl", 60_000)
    .QueueArgument("x-max-length", 100_000));
```

### DeclareExchange

Declara uma exchange adicional na inicialização:

```csharp
rabbit.DeclareExchange("audit.events", "fanout");
```

### Topologia criada

Para `Consume<T, H>("billing.orders")`:

| Recurso | Nome | Detalhe |
|---|---|---|
| Fila | `billing.orders` | Quorum, durável, `x-dead-letter-exchange = billing.orders.dlx`. |
| Exchange DLX | `billing.orders.dlx` | Tipo `fanout`. |
| Fila DLQ | `billing.orders.dlq` | Recebe as mensagens que falharam. |
| Binding | `billing.orders` ← exchange | `Bind(...)` ou a exchange padrão do tipo. |

---

## Kafka: tópicos

### Topic

Os tópicos usados por producers e consumers, e os respectivos `.dlt`, são criados automaticamente com os `TopicDefaults`. Use `Topic` para personalizar um deles:

```csharp
kafka.Topic("orders.order-created", t => t.Partitions(6).ReplicationFactor(3));
```

### Partitions e ReplicationFactor

```csharp
t.Partitions(12)            // limite de paralelismo dos consumers
t.ReplicationFactor(3)
```

### Retention

```csharp
t.Retention(TimeSpan.FromDays(7))     // retention.ms
```

### Compacted

Mantém só a última mensagem de cada chave:

```csharp
kafka.Topic("customers.snapshot", t => t.Compacted());   // cleanup.policy=compact
```

### Config

Qualquer configuração de tópico do Kafka:

```csharp
t.Config("min.insync.replicas", "2")
```

---

## Kafka: producers

### Produce

Sem configuração, publica no tópico com o nome do tipo em kebab-case:

```csharp
kafka.Produce<OrderCreated>();   // tópico "order-created"
```

### ToTopic

```csharp
kafka.Produce<OrderCreated>(p => p.ToTopic("orders.order-created").WithKey(o => o.OrderId.ToString()));
```

Use [WithKey](#withkey) sempre que a ordem importar: mensagens com a mesma chave vão para a mesma partição.

### UseAvro

```csharp
kafka.Produce<OrderPlaced>(p => p.ToTopic("orders.order-placed").UseAvro());
```

Veja [Avro e Schema Registry](#avro-e-schema-registry).

---

## Kafka: consumers

### Consume

```csharp
kafka.Consume<OrderCreated, OrderCreatedHandler>("orders.order-created");
```

O consumer group padrão é `Consumer:GroupId` ou o `ServiceName`.

### GroupId

```csharp
kafka.Consume<OrderCreated, OrderCreatedHandler>("orders.order-created", c => c.GroupId("billing"));
```

O mesmo tópico pode ter vários consumers no mesmo serviço, desde que em grupos diferentes.

### StartFrom

Define onde começar quando o grupo ainda não tem offset salvo:

```csharp
c.StartFrom(AutoOffsetReset.Latest)
```

### UseAvro

```csharp
kafka.Consume<OrderPlaced, OrderPlacedHandler>("orders.order-placed", c => c.UseAvro());
```

---

## Avro e Schema Registry

1. Escreva o schema (`order-placed.avsc`):

```json
{
  "type": "record", "name": "OrderPlaced", "namespace": "Orders.Contracts",
  "fields": [
    { "name": "OrderId", "type": "string" },
    { "name": "Amount", "type": "double" }
  ]
}
```

2. Gere a classe C#:

```bash
dotnet tool install --global Apache.Avro.Tools
avrogen -s order-placed.avsc ./Contracts
```

3. Configure o Schema Registry e use `UseAvro()`:

```json
"Kafka": { "SchemaRegistry": { "Url": "http://schema-registry:8081" } }
```

```csharp
kafka.Produce<OrderPlaced>(p => p.UseAvro());
kafka.Consume<OrderPlaced, OrderPlacedHandler>("order-placed", c => c.UseAvro());
```

> - O tipo precisa implementar `ISpecificRecord` (é o que o avrogen gera) ou ser `GenericRecord`. Caso contrário, a aplicação falha no registro.
> - Sem `SchemaRegistry:Url`, a aplicação falha ao subir.
> - O formato é o wire format do Confluent: magic byte + schema id + payload.

---

## Opções comuns

Valem para RabbitMQ e Kafka.

### WithKey

Disponível em producers. A chave define a partição no Kafka e a routing key no RabbitMQ.

```csharp
p.WithKey(o => o.OrderId.ToString())
```

### Retry

Disponível em consumers. Sobrescreve o `Messaging:Retry` global.

```csharp
c.Retry(5)                                         // 5 retries, 1s com backoff exponencial
c.Retry(5, TimeSpan.FromMilliseconds(200))
c.Retry(5, TimeSpan.FromSeconds(2), exponentialBackoff: false)
c.Retry(r => { r.MaxRetries = 5; r.MaxDelay = TimeSpan.FromSeconds(10); })
```

### NoRetry

A primeira falha já vai para a dead-letter:

```csharp
c.NoRetry()
```

### DoNotRetryOn

Exceções desse tipo (ou derivadas) vão direto para a dead-letter:

```csharp
c.DoNotRetryOn<ValidationException>()
```

### DeadLetter

A dead-letter vem ligada por padrão. Desligada, a mensagem que falhar é descartada.

```csharp
c.DeadLetter(false)
```

### Concurrency

Mensagens processadas em paralelo por instância do serviço:

```csharp
c.Concurrency(4)
```

> No Kafka, o paralelismo efetivo é limitado pelo número de partições do tópico.

### UseSerializer

Disponível em producers e consumers:

```csharp
p.UseSerializer(new JsonMessageSerializer(myJsonOptions));
c.UseSerializer<MyProtobufSerializer>();     // resolvido do DI
```

---

## IMessageProducer

Injete `IMessageProducer` em qualquer serviço (ele é singleton). O destino de cada tipo vem do registro feito com `Produce<T>()`.

### PublishAsync

```csharp
await producer.PublishAsync(new OrderCreated(id, total), ct);
```

O `await` só termina depois da confirmação do broker: publisher confirms no RabbitMQ, `acks=all` no Kafka.

### PublishOptions

Tudo é opcional e vale só para esta publicação:

```csharp
var options = new PublishOptions
{
    Key = order.CustomerId.ToString(),    // partição / routing key
    Destination = "orders.priority",      // outro tópico, exchange ou fila
    MessageId = order.Id.ToString(),      // padrão: GUID novo
    CorrelationId = correlationId,        // padrão: trace id atual
};
options.Headers["tenant"] = tenantId;

await producer.PublishAsync(message, options, ct);
```

### PublishBatchAsync

Publica em paralelo e aguarda todas as confirmações:

```csharp
await producer.PublishBatchAsync(orders.Select(o => new OrderCreated(o.Id, o.Total)), ct);
```

---

## IMessageHandler

```csharp
public sealed class OrderCreatedHandler(BillingDbContext db) : IMessageHandler<OrderCreated>
{
    public async Task HandleAsync(MessageContext<OrderCreated> context, CancellationToken ct)
    {
        db.Invoices.Add(Invoice.From(context.Message));
        await db.SaveChangesAsync(ct);
    }
}
```

- **Retornar** confirma a mensagem (ack no RabbitMQ, offset marcado no Kafka).
- **Lançar exceção** aciona o [retry](#retry-e-dead-letter) e, esgotadas as tentativas, a dead-letter.
- O handler é criado **por mensagem, em um escopo próprio**, então pode injetar serviços `Scoped` como o `DbContext`.
- A entrega é **at-least-once**: a mesma mensagem pode chegar mais de uma vez. Faça o handler idempotente, por exemplo usando `MessageId`.

### MessageContext

| Propriedade | Conteúdo |
|---|---|
| `Message` | Mensagem desserializada. |
| `MessageId` | Id único da mensagem. |
| `CorrelationId` | Correlation id do fluxo. |
| `Key` | Chave (Kafka) ou routing key (RabbitMQ). |
| `Source` | Fila ou tópico de origem. |
| `Transport` | `rabbitmq` ou `kafka`. |
| `Timestamp` | Momento em que a mensagem foi produzida. |
| `Attempt` | Tentativa atual (começa em 1). |
| `Headers` | Todos os headers, sem diferenciar maiúsculas. |

---

## Retry e dead-letter

```
mensagem → handler ──ok──→ ack / offset marcado
              │
           exceção → retry (1s, 2s, 4s...) → esgotou → dead-letter → ack / offset marcado
JSON inválido ──────────────────────────────────────→ dead-letter (sem retry)
```

| Transporte | Dead-letter |
|---|---|
| RabbitMQ | Fila `{fila}.dlq` (via exchange `{fila}.dlx`) |
| Kafka | Tópico `{topico}.dlt` |

A mensagem vai para a dead-letter com o corpo e os headers originais, mais estes headers:

| Header | Conteúdo |
|---|---|
| `x-exception-type` | Tipo da exceção. |
| `x-exception-message` | Mensagem da exceção. |
| `x-exception-stacktrace` | Stack trace, truncado em 4 KB. |
| `x-failure-reason` | `handler` ou `deserialization`. |
| `x-original-source` | Fila ou tópico de origem. |
| `x-attempts` | Tentativas feitas. |
| `x-failed-at` | Data/hora da falha (UTC). |

Se o envio para a dead-letter falhar, a mensagem **não é perdida**: no RabbitMQ ela volta para a fila; no Kafka o offset não avança e a mensagem é reprocessada.

> O retry é em memória e bloqueia aquela mensagem enquanto espera. No Kafka, isso segura a partição. Mantenha `MaxRetries × MaxDelay` bem abaixo de `MaxPollIntervalMs` (5 min).

---

## Headers padronizados

Toda mensagem publicada leva:

| Header | Exemplo |
|---|---|
| `message-id` | `9f1c...` |
| `correlation-id` | trace id atual ou o `message-id` |
| `message-type` | `OrderCreated` |
| `content-type` | `application/json` ou `application/vnd.confluent.avro` |
| `produced-at` | `2026-12-01T13:45:00.0000000+00:00` |
| `producer` | `orders-api` |
| `traceparent` | contexto W3C do trace |

Os nomes estão disponíveis como constantes em `MessageHeaders`, por exemplo `context.Headers[MessageHeaders.Producer]`.

---

## Tracing e correlation id

O consumer continua o trace do producer (header `traceparent`). Para exportar os spans no OpenTelemetry, registre a fonte:

```csharp
builder.Services.AddOpenTelemetry().WithTracing(t => t.AddSource(MessagingTelemetry.SourceName));
```

Mesmo sem OpenTelemetry, o handler roda com `Activity.Current` no mesmo trace. Com isso, chamadas feitas com o `BuildingBlocks.Http` dentro do handler propagam o mesmo correlation id automaticamente.

Se o producer definiu um `CorrelationId` próprio e você quer propagar esse valor via HTTP:

```csharp
using (CorrelationContext.BeginScope(context.CorrelationId!))
{
    await catalog.GetProductAsync(id, ct);
}
```

---

## Serialização customizada

O padrão é JSON (System.Text.Json, camelCase). Para usar outro formato, implemente `IMessageSerializer`:

```csharp
public sealed class ProtobufSerializer : IMessageSerializer
{
    public string ContentType => "application/x-protobuf";
    public ValueTask<byte[]> SerializeAsync<T>(T message, MessageSerializationContext ctx, CancellationToken ct = default) => ...;
    public ValueTask<T?> DeserializeAsync<T>(ReadOnlyMemory<byte> data, MessageSerializationContext ctx, CancellationToken ct = default) => ...;
}
```

Depois, aplique a todos os producers e consumers ou só a um deles:

```csharp
messaging.UseDefaultSerializer<ProtobufSerializer>();        // todos
p.UseSerializer<ProtobufSerializer>();                       // um producer
c.UseSerializer<ProtobufSerializer>();                       // um consumer
```

---

## Testes

**Handler**: instancie o handler e chame-o diretamente.

```csharp
var handler = new OrderCreatedHandler(db);
await handler.HandleAsync(new MessageContext<OrderCreated>
{
    Message = new OrderCreated(id, 10m), MessageId = "m1", Source = "test", Transport = "test",
}, CancellationToken.None);
```

**Quem publica**: faça mock de `IMessageProducer` (NSubstitute, Moq):

```csharp
await producer.Received().PublishAsync(Arg.Is<OrderCreated>(o => o.OrderId == id), Arg.Any<CancellationToken>());
```

**Integração**: use Testcontainers (`Testcontainers.RabbitMq`, `Testcontainers.Kafka`) e aponte `ConnectionString` / `BootstrapServers` para o container.

---

## Troubleshooting

| Sintoma | Causa | Correção |
|---|---|---|
| `PRECONDITION_FAILED - inequivalent arg 'x-queue-type'` | A fila já existe com outros argumentos (tipo, DLX, TTL). | Apague e recrie a fila, ou use um novo nome. O RabbitMQ não altera os argumentos de uma fila existente. |
| `Nenhum producer registrado para 'X'` | Faltou `Produce<X>()`. | Registre com `rabbit.Produce<X>()` ou `kafka.Produce<X>()`. |
| `O tipo 'X' já tem um producer registrado` | O mesmo tipo foi registrado duas vezes. | Cada tipo tem um único destino; para outro destino numa chamada específica, use `PublishOptions.Destination`. |
| `PublishReturnException` ao usar `ToQueue` | A fila de destino não existe. | Suba primeiro o serviço consumidor (ele declara a fila) ou crie a fila manualmente. |
| `UseAvro() exige ... ISpecificRecord` | O tipo não foi gerado pelo avrogen. | Gere a classe a partir do `.avsc`. |
| `SchemaRegistry:Url é obrigatório` | `UseAvro()` foi usado sem configurar o Schema Registry. | Configure `Messaging:Kafka:SchemaRegistry:Url`. |
| Consumer Kafka parado e logs de rebalance | O processamento (com retries) passa do `MaxPollIntervalMs`. | Reduza o retry ou aumente `Consumer:MaxPollIntervalMs`. |
| `Concurrency(8)`, mas só 3 consumers trabalham | O tópico tem 3 partições. | Aumente as partições do tópico. |
| Mensagem processada duas vezes | Entrega at-least-once (restart ou rebalance antes do commit). | Faça o handler idempotente. |
| A aplicação não sobe: `RabbitMQ indisponível` | O broker está fora do ar e as `ConnectRetries` se esgotaram. | Verifique a conexão; aumente `ConnectRetries` em ambientes com subida lenta. |
| Tópicos não são criados em produção | `AutoCreateTopics: false` ou falta de permissão de ACL. | Crie os tópicos e os `.dlt` via IaC, ou conceda permissão de `CREATE`. |
