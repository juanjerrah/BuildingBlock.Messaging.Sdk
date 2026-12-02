using System.Diagnostics;
using System.Text;
using BuildingBlocks.Messaging.Transport;
using Microsoft.Extensions.DependencyInjection;

namespace BuildingBlocks.Messaging.Tests;

public sealed class ProducerTests
{
    private static (ServiceProvider Provider, FakeTransport Transport) Build(Action<FakeProducerRegistration>? configure = null)
    {
        var provider = TestHost.Build(m =>
        {
            var registration = new FakeProducerRegistration(typeof(OrderCreated), "orders.events");
            configure?.Invoke(registration);
            m.AddProducer(registration);
        });
        return (provider, provider.GetRequiredService<FakeTransport>());
    }

    [Fact]
    public async Task Publish_envia_corpo_json_e_headers_padronizados()
    {
        var (provider, transport) = Build(r => r.KeySelector = m => ((OrderCreated)m).OrderId.ToString());
        await using var _ = provider;
        var order = new OrderCreated(Guid.NewGuid(), 10.5m, "Paid");

        await provider.GetRequiredService<IMessageProducer>().PublishAsync(order, TestContext.Current.CancellationToken);

        var sent = Assert.Single(transport.Sent);
        Assert.Equal("orders.events", sent.Destination);
        Assert.Equal(order.OrderId.ToString(), sent.Key);
        Assert.Equal($$"""{"orderId":"{{order.OrderId}}","total":10.5,"status":"Paid"}""", Encoding.UTF8.GetString(sent.Body));
        Assert.Equal("OrderCreated", sent.Headers[MessageHeaders.MessageType]);
        Assert.Equal("application/json", sent.Headers[MessageHeaders.ContentType]);
        Assert.Equal("orders-api", sent.Headers[MessageHeaders.Producer]);
        Assert.Equal(sent.MessageId, sent.Headers[MessageHeaders.CorrelationId]);
        Assert.True(DateTimeOffset.TryParse(sent.Headers[MessageHeaders.ProducedAt], out var producedAt) && producedAt.Offset == TimeSpan.Zero);
    }

    [Fact]
    public async Task PublishOptions_sobrescreve_destino_chave_ids_e_headers()
    {
        var (provider, transport) = Build();
        await using var _ = provider;
        var options = new PublishOptions { Key = "k1", Destination = "outro", MessageId = "m1", CorrelationId = "c1" };
        options.Headers["tenant"] = "acme";

        await provider.GetRequiredService<IMessageProducer>()
            .PublishAsync(new OrderCreated(Guid.NewGuid(), 1, "New"), options, TestContext.Current.CancellationToken);

        var sent = Assert.Single(transport.Sent);
        Assert.Equal(("outro", "k1", "m1", "c1", "acme"),
            (sent.Destination, sent.Key, sent.MessageId, sent.Headers[MessageHeaders.CorrelationId], sent.Headers["tenant"]));
    }

    [Fact]
    public async Task Publish_dentro_de_uma_activity_propaga_traceparent_e_usa_trace_id_como_correlation()
    {
        var (provider, transport) = Build();
        await using var _ = provider;
        using var activity = new Activity("request").Start();

        await provider.GetRequiredService<IMessageProducer>()
            .PublishAsync(new OrderCreated(Guid.NewGuid(), 1, "New"), TestContext.Current.CancellationToken);

        var sent = Assert.Single(transport.Sent);
        Assert.Equal(activity.TraceId.ToHexString(), sent.Headers[MessageHeaders.CorrelationId]);
        Assert.Contains(activity.TraceId.ToHexString(), sent.Headers[MessageHeaders.TraceParent], StringComparison.Ordinal);
    }

    [Fact]
    public async Task PublishBatch_envia_todas_as_mensagens()
    {
        var (provider, transport) = Build();
        await using var _ = provider;
        var orders = Enumerable.Range(1, 5).Select(i => new OrderCreated(Guid.NewGuid(), i, "New"));

        await provider.GetRequiredService<IMessageProducer>().PublishBatchAsync(orders, TestContext.Current.CancellationToken);

        Assert.Equal(5, transport.Sent.Count);
    }

    [Fact]
    public async Task Publish_sem_registro_lanca_excecao_explicativa()
    {
        await using var provider = TestHost.Build(_ => { });

        var exception = await Assert.ThrowsAsync<InvalidOperationException>(() =>
            provider.GetRequiredService<IMessageProducer>().PublishAsync(new OrderCreated(Guid.NewGuid(), 1, "New"), TestContext.Current.CancellationToken));

        Assert.Contains("Produce<OrderCreated>", exception.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void Registrar_o_mesmo_tipo_duas_vezes_falha_no_registro()
    {
        Assert.Throws<InvalidOperationException>(() => TestHost.Build(m =>
        {
            m.AddProducer(new FakeProducerRegistration(typeof(OrderCreated), "a"));
            m.AddProducer(new FakeProducerRegistration(typeof(OrderCreated), "b"));
        }));
    }

    [Theory]
    [InlineData(typeof(OrderCreated), "order-created")]
    [InlineData(typeof(HTTPRequestReceived), "http-request-received")]
    [InlineData(typeof(V2Event), "v2-event")]
    public void KebabCase_converte_nome_do_tipo(Type type, string expected) =>
        Assert.Equal(expected, MessageNaming.KebabCase(type));

    private sealed class HTTPRequestReceived;

    private sealed class V2Event;
}
