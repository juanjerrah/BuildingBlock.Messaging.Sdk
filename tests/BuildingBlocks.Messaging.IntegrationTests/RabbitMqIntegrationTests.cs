using System.Text;
using BuildingBlocks.Messaging.Transport;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using RabbitMQ.Client;
using Testcontainers.RabbitMq;

namespace BuildingBlocks.Messaging.IntegrationTests;

public sealed class RabbitMqFixture : IAsyncLifetime
{
    private RabbitMqContainer? _container;

    public string ConnectionString => _container!.GetConnectionString();

    public async ValueTask InitializeAsync()
    {
        if (!Docker.IsAvailable)
        {
            return;
        }

        _container = new RabbitMqBuilder("rabbitmq:4.1-management").Build();
        await _container.StartAsync();
    }

    public async ValueTask DisposeAsync()
    {
        if (_container is not null)
        {
            await _container.DisposeAsync();
        }
    }
}

public sealed class RabbitMqIntegrationTests(RabbitMqFixture rabbit) : IClassFixture<RabbitMqFixture>
{
    private Dictionary<string, string?> Config() => new()
    {
        ["Messaging:ServiceName"] = "it-rabbit",
        ["Messaging:RabbitMq:ConnectionString"] = rabbit.ConnectionString,
        ["Messaging:Retry:Delay"] = "00:00:00.010",
    };

    [Fact]
    public async Task Evento_publicado_numa_exchange_chega_ao_consumer_com_headers()
    {
        Docker.EnsureAvailable();
        var id = Guid.NewGuid().ToString("N");
        using var host = await TestApp.StartAsync(Config(), m => m.UseRabbitMq(r => r
            .Produce<IntegrationEvent>(p => p.ToExchange($"it.events.{id}").WithRoutingKey("created"))
            .Consume<IntegrationEvent, CollectingHandler>($"it.q.{id}", c => c.Bind($"it.events.{id}", "created"))));

        var options = new PublishOptions { CorrelationId = "corr-" + id };
        options.Headers["tenant"] = "acme";
        await host.Services.GetRequiredService<IMessageProducer>()
            .PublishAsync(new IntegrationEvent(id, "olá"), options, TestContext.Current.CancellationToken);

        var received = await Inbox.WaitAsync(id);
        Assert.Equal(("olá", "corr-" + id, "acme", "created", "rabbitmq"),
            (received.Message.Payload, received.CorrelationId, received.Headers["tenant"], received.Key, received.Transport));
        await host.StopAsync(TestContext.Current.CancellationToken);
    }

    [Fact]
    public async Task Comando_enviado_direto_para_fila_e_consumido()
    {
        Docker.EnsureAvailable();
        var id = Guid.NewGuid().ToString("N");
        using var host = await TestApp.StartAsync(Config(), m => m.UseRabbitMq(r => r
            .Produce<IntegrationEvent>(p => p.ToQueue($"it.cmd.{id}"))
            .Consume<IntegrationEvent, CollectingHandler>($"it.cmd.{id}", c => c.WithoutBinding())));

        await host.Services.GetRequiredService<IMessageProducer>()
            .PublishAsync(new IntegrationEvent(id, "cmd"), TestContext.Current.CancellationToken);

        Assert.Equal("cmd", (await Inbox.WaitAsync(id)).Message.Payload);
        await host.StopAsync(TestContext.Current.CancellationToken);
    }

    [Fact]
    public async Task Falha_apos_retries_vai_para_a_dlq_com_dados_do_erro()
    {
        Docker.EnsureAvailable();
        var id = Guid.NewGuid().ToString("N");
        var queue = $"it.fail.{id}";
        using var host = await TestApp.StartAsync(Config(), m => m.UseRabbitMq(r => r
            .Produce<IntegrationEvent>(p => p.ToExchange($"it.fail-events.{id}"))
            .Consume<IntegrationEvent, FailingHandler>(queue, c => c.Bind($"it.fail-events.{id}").Retry(2, TimeSpan.FromMilliseconds(10)))));

        await host.Services.GetRequiredService<IMessageProducer>()
            .PublishAsync(new IntegrationEvent(id, "x"), TestContext.Current.CancellationToken);

        var factory = new ConnectionFactory { Uri = new Uri(rabbit.ConnectionString) };
        await using var connection = await factory.CreateConnectionAsync(TestContext.Current.CancellationToken);
        await using var channel = await connection.CreateChannelAsync(cancellationToken: TestContext.Current.CancellationToken);

        BasicGetResult? dead = null;
        for (var i = 0; i < 100 && dead is null; i++)
        {
            dead = await channel.BasicGetAsync($"{queue}.dlq", autoAck: true, TestContext.Current.CancellationToken);
            if (dead is null)
            {
                await Task.Delay(200, TestContext.Current.CancellationToken);
            }
        }

        Assert.NotNull(dead);
        string Header(string name) => Encoding.UTF8.GetString((byte[])dead.BasicProperties.Headers![name]!);
        Assert.Equal(("System.InvalidOperationException", "3", queue),
            (Header(MessageHeaders.ExceptionType), Header(MessageHeaders.Attempts), Header(MessageHeaders.OriginalSource)));
        Assert.Contains(id, Encoding.UTF8.GetString(dead.Body.Span), StringComparison.Ordinal);
        await host.StopAsync(TestContext.Current.CancellationToken);
    }
}
