using System.Text;
using BuildingBlocks.Messaging.RabbitMq;
using BuildingBlocks.Messaging.Transport;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using RabbitMQ.Client;

namespace BuildingBlocks.Messaging.Tests;

public sealed class RabbitMqTests
{
    private static RabbitMqTopology Topology(Action<RabbitMqBuilder> configure, Dictionary<string, string?>? config = null)
    {
        using var provider = TestHost.Build(m => m.UseRabbitMq(configure), config);
        return RabbitMqTopology.Build(
            provider.GetRequiredService<IOptions<RabbitMqSettings>>().Value,
            provider.GetServices<ProducerRegistration>().OfType<RabbitMqProducerRegistration>(),
            provider.GetServices<RabbitMqConsumerDefinition>(),
            provider.GetServices<RabbitMqExchangeDefinition>());
    }

    [Fact]
    public void Consumer_padrao_cria_fila_quorum_com_dlq_e_binding_na_exchange_do_tipo()
    {
        var topology = Topology(r => r.Consume<OrderCreated, RecordingHandler>("billing.order-created"));

        var queue = topology.Queues.Single(q => q.Name == "billing.order-created");
        Assert.Equal("quorum", queue.Arguments["x-queue-type"]);
        Assert.Equal("billing.order-created.dlx", queue.Arguments["x-dead-letter-exchange"]);
        Assert.Contains(new ExchangeDeclaration("billing.order-created.dlx", "fanout"), topology.Exchanges);
        Assert.Contains(topology.Queues, q => q.Name == "billing.order-created.dlq");
        Assert.Contains(new BindingDeclaration("billing.order-created.dlq", "billing.order-created.dlx", ""), topology.Bindings);
        Assert.Contains(new ExchangeDeclaration("order-created", "topic"), topology.Exchanges);
        Assert.Contains(new BindingDeclaration("billing.order-created", "order-created", "#"), topology.Bindings);
    }

    [Fact]
    public void Consumer_customizado_respeita_bindings_tipo_de_fila_argumentos_e_sem_dlq()
    {
        var topology = Topology(r => r.Consume<OrderCreated, RecordingHandler>("q1", c => c
            .Bind("orders.events", "order.created")
            .Bind("orders.events", "order.updated")
            .QueueType(RabbitMqQueueType.Classic)
            .QueueArgument("x-message-ttl", 60000)
            .DeadLetter(false)));

        var queue = Assert.Single(topology.Queues);
        Assert.Equal("classic", queue.Arguments["x-queue-type"]);
        Assert.Equal(60000, queue.Arguments["x-message-ttl"]);
        Assert.False(queue.Arguments.ContainsKey("x-dead-letter-exchange"));
        Assert.Equal(2, topology.Bindings.Count);
        Assert.Equal(new ExchangeDeclaration("orders.events", "topic"), Assert.Single(topology.Exchanges));
    }

    [Fact]
    public void Producers_declaram_exchange_mas_envio_para_fila_nao()
    {
        var topology = Topology(r => r
            .Produce<OrderCreated>(p => p.ToExchange("orders.events", "direct").WithRoutingKey("created"))
            .Produce<ChargeOrder>(p => p.ToQueue("payments.charge-order")));

        Assert.Equal(new ExchangeDeclaration("orders.events", "direct"), Assert.Single(topology.Exchanges));
        Assert.Empty(topology.Queues);
    }

    [Fact]
    public void WithoutBinding_nao_liga_a_fila_a_nenhuma_exchange()
    {
        var topology = Topology(r => r.Consume<OrderCreated, RecordingHandler>("cmd", c => c.WithoutBinding().DeadLetter(false)));

        Assert.Empty(topology.Bindings);
        Assert.Empty(topology.Exchanges);
    }

    [Fact]
    public void Mesma_exchange_com_tipos_diferentes_e_rejeitada() =>
        Assert.Throws<InvalidOperationException>(() => Topology(r => r
            .Produce<OrderCreated>(p => p.ToExchange("x", "fanout"))
            .Consume<OrderCreated, RecordingHandler>("q", c => c.Bind("x", "#", "topic"))));

    [Fact]
    public void Mesma_fila_com_dois_consumers_e_rejeitada() =>
        Assert.Throws<InvalidOperationException>(() => TestHost.Build(m => m.UseRabbitMq(r => r
            .Consume<OrderCreated, RecordingHandler>("q")
            .Consume<OrderCreated, RecordingHandler>("q"))));

    [Fact]
    public void Headers_padronizados_viram_propriedades_amqp_e_voltam_iguais()
    {
        var headers = new Dictionary<string, string>
        {
            [MessageHeaders.MessageId] = "m1",
            [MessageHeaders.CorrelationId] = "c1",
            [MessageHeaders.ContentType] = "application/json",
            [MessageHeaders.MessageType] = "OrderCreated",
            ["tenant"] = "acme",
        };

        var properties = RabbitMqHeaders.CreateProperties(headers);

        Assert.Equal(("m1", "c1", "application/json", "OrderCreated", true),
            (properties.MessageId, properties.CorrelationId, properties.ContentType, properties.Type, properties.Persistent));

        // Na entrega, o client devolve strings AMQP como byte[].
        properties.Headers = properties.Headers!.ToDictionary(h => h.Key, h => (object?)Encoding.UTF8.GetBytes((string)h.Value!));
        var read = RabbitMqHeaders.Read(properties);
        Assert.Equal("acme", read["tenant"]);
        Assert.Equal("m1", read["MESSAGE-ID"]);
    }

    [Fact]
    public void Mensagem_de_outro_sistema_usa_propriedades_amqp_nativas()
    {
        var read = RabbitMqHeaders.Read(new BasicProperties { MessageId = "ext-1", CorrelationId = "ext-c", Type = "Legacy" });

        Assert.Equal(("ext-1", "ext-c", "Legacy"), (read[MessageHeaders.MessageId], read[MessageHeaders.CorrelationId], read[MessageHeaders.MessageType]));
    }

    [Fact]
    public void Configuracao_vem_do_appsettings_e_connection_string_tem_prioridade()
    {
        using var provider = TestHost.Build(m => m.UseRabbitMq(_ => { }), new()
        {
            ["Messaging:RabbitMq:ConnectionString"] = "amqp://app:secret@rabbit.internal:5673/orders",
            ["Messaging:RabbitMq:PrefetchCount"] = "50",
            ["Messaging:RabbitMq:QueueType"] = "Classic",
        });

        var settings = provider.GetRequiredService<IOptions<RabbitMqSettings>>().Value;
        var factory = provider.GetRequiredService<RabbitMqConnectionProvider>().CreateFactory();

        Assert.Equal((50, RabbitMqQueueType.Classic), (settings.PrefetchCount, settings.QueueType));
        Assert.Equal(("rabbit.internal", 5673, "orders", "app", "orders-api"),
            (factory.HostName, factory.Port, factory.VirtualHost, factory.UserName, factory.ClientProvidedName));
    }

    private sealed record ChargeOrder(Guid OrderId);
}
