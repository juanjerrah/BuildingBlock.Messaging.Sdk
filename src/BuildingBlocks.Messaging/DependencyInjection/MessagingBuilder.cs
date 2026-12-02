using System.Text.Json;
using BuildingBlocks.Messaging.Serialization;
using BuildingBlocks.Messaging.Transport;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;

namespace BuildingBlocks.Messaging.DependencyInjection;

internal sealed class MessagingBuilder(IServiceCollection services, IConfiguration? configuration) : IMessagingBuilder
{
    private readonly HashSet<Type> _producedTypes = [];

    public IServiceCollection Services { get; } = services;

    public IConfiguration? Configuration { get; } = configuration;

    public void AddProducer(ProducerRegistration registration)
    {
        ArgumentNullException.ThrowIfNull(registration);

        if (!_producedTypes.Add(registration.MessageType))
        {
            throw new InvalidOperationException(
                $"O tipo '{registration.MessageType.Name}' já tem um producer registrado. Cada tipo de mensagem deve ter um único destino.");
        }

        Services.AddSingleton(registration);
    }

    public IMessagingBuilder ConfigureJson(Action<JsonSerializerOptions> configure)
    {
        ArgumentNullException.ThrowIfNull(configure);
        Services.Configure(MessagingServiceCollectionExtensions.JsonOptionsName, configure);
        return this;
    }

    public IMessagingBuilder UseDefaultSerializer<TSerializer>()
        where TSerializer : class, IMessageSerializer
    {
        Services.AddSingleton<IMessageSerializer, TSerializer>();
        return this;
    }
}
