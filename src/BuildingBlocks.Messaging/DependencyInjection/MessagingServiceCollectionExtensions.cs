using System.Reflection;
using System.Text.Json;
using BuildingBlocks.Messaging;
using BuildingBlocks.Messaging.Configuration;
using BuildingBlocks.Messaging.Consuming;
using BuildingBlocks.Messaging.DependencyInjection;
using BuildingBlocks.Messaging.Producing;
using BuildingBlocks.Messaging.Serialization;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Options;

#pragma warning disable IDE0130 // Namespace de DI para as extensões aparecerem sem using no Program.cs.
namespace Microsoft.Extensions.DependencyInjection;
#pragma warning restore IDE0130

/// <summary>Registro do building block de mensageria.</summary>
public static class MessagingServiceCollectionExtensions
{
    internal const string JsonOptionsName = "BuildingBlocks.Messaging";

    /// <summary>
    /// Registra a mensageria lendo a seção informada (normalmente <c>Messaging</c>) do appsettings.
    /// </summary>
    /// <example>
    /// <code>
    /// builder.Services.AddMessaging(builder.Configuration.GetSection("Messaging"), messaging =>
    /// {
    ///     messaging.UseRabbitMq(rabbit => rabbit.Produce&lt;OrderCreated&gt;());
    /// });
    /// </code>
    /// </example>
    public static IServiceCollection AddMessaging(this IServiceCollection services, IConfiguration configuration, Action<IMessagingBuilder> configure)
    {
        ArgumentNullException.ThrowIfNull(configuration);
        return services.AddMessagingCore(configuration, configure);
    }

    /// <summary>Registra a mensageria configurada apenas por código.</summary>
    public static IServiceCollection AddMessaging(this IServiceCollection services, Action<IMessagingBuilder> configure) =>
        services.AddMessagingCore(null, configure);

    private static IServiceCollection AddMessagingCore(this IServiceCollection services, IConfiguration? configuration, Action<IMessagingBuilder> configure)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(configure);

        var options = services.AddOptions<MessagingSettings>();
        if (configuration is not null)
        {
            options.Bind(configuration);
        }

        options
            .PostConfigure(s => s.ServiceName ??= Assembly.GetEntryAssembly()?.GetName().Name)
            .Validate(s => s.Retry.MaxRetries >= 0, "Messaging:Retry:MaxRetries não pode ser negativo.")
            .ValidateOnStart();

        services.AddOptions<JsonSerializerOptions>(JsonOptionsName).Configure(json =>
        {
            json.PropertyNamingPolicy = JsonNamingPolicy.CamelCase;
            json.PropertyNameCaseInsensitive = true;
            json.NumberHandling = System.Text.Json.Serialization.JsonNumberHandling.AllowReadingFromString;
        });

        services.TryAddSingleton(TimeProvider.System);
        services.TryAddSingleton<IMessageSerializer>(sp =>
            new JsonMessageSerializer(sp.GetRequiredService<IOptionsMonitor<JsonSerializerOptions>>().Get(JsonOptionsName)));
        services.TryAddSingleton<MessageDispatcher>();
        services.TryAddSingleton<ProducerRegistry>();
        services.TryAddSingleton<IMessageProducer, MessageProducer>();

        configure(new MessagingBuilder(services, configuration));
        return services;
    }
}
