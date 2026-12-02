using BuildingBlocks.Messaging.Configuration;
using Confluent.Kafka;
using Microsoft.Extensions.Options;

namespace BuildingBlocks.Messaging.Kafka;

/// <summary>Monta as configurações do librdkafka a partir de <see cref="KafkaSettings"/>.</summary>
internal sealed class KafkaClientConfigFactory(IOptions<KafkaSettings> settings, IOptions<MessagingSettings> messagingSettings)
{
    public ProducerConfig CreateProducerConfig()
    {
        var s = settings.Value.Producer;
        var config = new ProducerConfig(CreateClientConfig())
        {
            Acks = s.Acks,
            EnableIdempotence = s.EnableIdempotence,
        };

        if (s.LingerMs is { } linger)
        {
            config.LingerMs = linger;
        }

        if (s.CompressionType is { } compression)
        {
            config.CompressionType = compression;
        }

        if (s.MessageTimeoutMs is { } timeout)
        {
            config.MessageTimeoutMs = timeout;
        }

        return config;
    }

    public ConsumerConfig CreateConsumerConfig(KafkaConsumerDefinition definition)
    {
        var s = settings.Value.Consumer;
        var config = new ConsumerConfig(CreateClientConfig())
        {
            GroupId = definition.GroupId ?? s.GroupId ?? messagingSettings.Value.ServiceName,
            AutoOffsetReset = definition.AutoOffsetReset ?? s.AutoOffsetReset,

            // At-least-once: o offset só é marcado (StoreOffset) depois do processamento; o commit é periódico.
            EnableAutoCommit = true,
            EnableAutoOffsetStore = false,
        };

        if (s.SessionTimeoutMs is { } session)
        {
            config.SessionTimeoutMs = session;
        }

        if (s.MaxPollIntervalMs is { } maxPoll)
        {
            config.MaxPollIntervalMs = maxPoll;
        }

        return config;
    }

    public AdminClientConfig CreateAdminConfig() => new(CreateClientConfig());

    private ClientConfig CreateClientConfig()
    {
        var s = settings.Value;
        var config = new ClientConfig(new Dictionary<string, string>(s.Properties))
        {
            BootstrapServers = s.BootstrapServers,
            ClientId = s.ClientId ?? messagingSettings.Value.ServiceName,
        };

        if (s.SecurityProtocol is { } protocol)
        {
            config.SecurityProtocol = protocol;
        }

        if (s.SaslMechanism is { } mechanism)
        {
            config.SaslMechanism = mechanism;
        }

        if (s.SaslUsername is not null)
        {
            config.SaslUsername = s.SaslUsername;
        }

        if (s.SaslPassword is not null)
        {
            config.SaslPassword = s.SaslPassword;
        }

        if (s.SslCaLocation is not null)
        {
            config.SslCaLocation = s.SslCaLocation;
        }

        return config;
    }
}
