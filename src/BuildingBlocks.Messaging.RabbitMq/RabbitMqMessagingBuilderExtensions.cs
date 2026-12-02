using BuildingBlocks.Messaging.DependencyInjection;
using BuildingBlocks.Messaging.RabbitMq;
using Microsoft.Extensions.DependencyInjection.Extensions;

#pragma warning disable IDE0130
namespace Microsoft.Extensions.DependencyInjection;
#pragma warning restore IDE0130

/// <summary>Registro do transporte RabbitMQ.</summary>
public static class RabbitMqMessagingBuilderExtensions
{
    /// <summary>Usa o RabbitMQ, lendo a conexão de <c>Messaging:RabbitMq</c>.</summary>
    public static IMessagingBuilder UseRabbitMq(this IMessagingBuilder messaging, Action<RabbitMqBuilder> configure)
    {
        ArgumentNullException.ThrowIfNull(messaging);
        ArgumentNullException.ThrowIfNull(configure);

        var services = messaging.Services;
        var options = services.AddOptions<RabbitMqSettings>();
        if (messaging.Configuration is not null)
        {
            options.Bind(messaging.Configuration.GetSection("RabbitMq"));
        }

        options
            .Validate(s => s.ConnectionString is { IsAbsoluteUri: true } || !string.IsNullOrWhiteSpace(s.Host),
                "Messaging:RabbitMq: informe Host ou ConnectionString.")
            .Validate(s => s.PrefetchCount > 0, "Messaging:RabbitMq:PrefetchCount deve ser maior que zero.")
            .Validate(s => s.ConsumerConcurrency >= 1, "Messaging:RabbitMq:ConsumerConcurrency deve ser pelo menos 1.")
            .ValidateOnStart();

        services.TryAddSingleton<RabbitMqConnectionProvider>();
        services.TryAddSingleton<RabbitMqTransport>();
        services.AddHostedService<RabbitMqHostedService>();

        configure(new RabbitMqBuilder(messaging));
        return messaging;
    }
}
