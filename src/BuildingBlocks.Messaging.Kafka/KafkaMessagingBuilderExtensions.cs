using BuildingBlocks.Messaging.DependencyInjection;
using BuildingBlocks.Messaging.Kafka;
using Microsoft.Extensions.DependencyInjection.Extensions;

#pragma warning disable IDE0130
namespace Microsoft.Extensions.DependencyInjection;
#pragma warning restore IDE0130

/// <summary>Registro do transporte Kafka.</summary>
public static class KafkaMessagingBuilderExtensions
{
    /// <summary>Usa o Kafka, lendo a configuração de <c>Messaging:Kafka</c>.</summary>
    public static IMessagingBuilder UseKafka(this IMessagingBuilder messaging, Action<KafkaBuilder> configure)
    {
        ArgumentNullException.ThrowIfNull(messaging);
        ArgumentNullException.ThrowIfNull(configure);

        var services = messaging.Services;
        var options = services.AddOptions<KafkaSettings>();
        if (messaging.Configuration is not null)
        {
            options.Bind(messaging.Configuration.GetSection("Kafka"));
        }

        options
            .Validate(s => !string.IsNullOrWhiteSpace(s.BootstrapServers), "Messaging:Kafka:BootstrapServers é obrigatório.")
            .Validate(s => s.Consumer.Concurrency >= 1, "Messaging:Kafka:Consumer:Concurrency deve ser pelo menos 1.")
            .ValidateOnStart();

        services.TryAddSingleton<KafkaClientConfigFactory>();
        services.TryAddSingleton<KafkaTransport>();
        services.TryAddSingleton<KafkaTopicManager>();
        services.AddHostedService<KafkaHostedService>();

        configure(new KafkaBuilder(messaging));
        return messaging;
    }
}
