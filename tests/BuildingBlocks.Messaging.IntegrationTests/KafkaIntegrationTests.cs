using System.Text;
using Confluent.Kafka;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Testcontainers.Kafka;

namespace BuildingBlocks.Messaging.IntegrationTests;

public sealed class KafkaFixture : IAsyncLifetime
{
    private KafkaContainer? _container;

    public string BootstrapServers => _container!.GetBootstrapAddress();

    public async ValueTask InitializeAsync()
    {
        if (!Docker.IsAvailable)
        {
            return;
        }

        _container = new KafkaBuilder("confluentinc/cp-kafka:7.9.0").Build();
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

public sealed class KafkaIntegrationTests(KafkaFixture kafka) : IClassFixture<KafkaFixture>
{
    private Dictionary<string, string?> Config() => new()
    {
        ["Messaging:ServiceName"] = "it-kafka",
        ["Messaging:Kafka:BootstrapServers"] = kafka.BootstrapServers,
        ["Messaging:Kafka:TopicDefaults:Partitions"] = "1",
        ["Messaging:Kafka:TopicDefaults:ReplicationFactor"] = "1",
    };

    [Fact]
    public async Task Mensagem_produzida_chega_ao_consumer_com_chave_e_headers()
    {
        Docker.EnsureAvailable();
        var id = Guid.NewGuid().ToString("N");
        using var host = await TestApp.StartAsync(Config(), m => m.UseKafka(k => k
            .Produce<IntegrationEvent>(p => p.ToTopic($"it.events.{id}").WithKey(e => e.TestId))
            .Consume<IntegrationEvent, CollectingHandler>($"it.events.{id}", c => c.GroupId($"g-{id}"))));

        await host.Services.GetRequiredService<IMessageProducer>()
            .PublishAsync(new IntegrationEvent(id, "olá"), TestContext.Current.CancellationToken);

        var received = await Inbox.WaitAsync(id);
        Assert.Equal(("olá", id, "kafka", "it-kafka"),
            (received.Message.Payload, received.Key, received.Transport, received.Headers[MessageHeaders.Producer]));
        await host.StopAsync(TestContext.Current.CancellationToken);
    }

    [Fact]
    public async Task Falha_apos_retries_vai_para_o_dead_letter_topic()
    {
        Docker.EnsureAvailable();
        var id = Guid.NewGuid().ToString("N");
        var topic = $"it.fail.{id}";
        using var host = await TestApp.StartAsync(Config(), m => m.UseKafka(k => k
            .Produce<IntegrationEvent>(p => p.ToTopic(topic))
            .Consume<IntegrationEvent, FailingHandler>(topic, c => c.GroupId($"g-{id}").Retry(1, TimeSpan.FromMilliseconds(10)))));

        await host.Services.GetRequiredService<IMessageProducer>()
            .PublishAsync(new IntegrationEvent(id, "x"), TestContext.Current.CancellationToken);

        using var consumer = new ConsumerBuilder<string?, byte[]>(new ConsumerConfig
        {
            BootstrapServers = kafka.BootstrapServers,
            GroupId = $"dlt-{id}",
            AutoOffsetReset = AutoOffsetReset.Earliest,
        }).Build();
        consumer.Subscribe($"{topic}.dlt");

        var dead = await Task.Run(() => consumer.Consume(TimeSpan.FromSeconds(60)), TestContext.Current.CancellationToken);
        consumer.Close();

        Assert.NotNull(dead);
        string Header(string name) => Encoding.UTF8.GetString(dead.Message.Headers.GetLastBytes(name));
        Assert.Equal(("System.InvalidOperationException", "2", topic),
            (Header(MessageHeaders.ExceptionType), Header(MessageHeaders.Attempts), Header(MessageHeaders.OriginalSource)));
        await host.StopAsync(TestContext.Current.CancellationToken);
    }
}
