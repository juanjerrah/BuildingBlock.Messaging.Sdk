using System.Text.Json;
using BuildingBlocks.Messaging.Serialization;
using BuildingBlocks.Messaging.Transport;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;

namespace BuildingBlocks.Messaging.DependencyInjection;

/// <summary>Builder recebido em <c>AddMessaging</c>; os transportes adicionam <c>UseRabbitMq</c>/<c>UseKafka</c> a ele.</summary>
public interface IMessagingBuilder
{
    /// <summary>Container de DI.</summary>
    IServiceCollection Services { get; }

    /// <summary>Seção <c>Messaging</c> do appsettings, quando informada.</summary>
    IConfiguration? Configuration { get; }

    /// <summary>Registra um producer (uso dos transportes). Lança exceção se o tipo já tiver producer.</summary>
    void AddProducer(ProducerRegistration registration);

    /// <summary>Customiza o JSON do serializer padrão.</summary>
    IMessagingBuilder ConfigureJson(Action<JsonSerializerOptions> configure);

    /// <summary>Substitui o serializer padrão de todos os producers e consumers.</summary>
    IMessagingBuilder UseDefaultSerializer<TSerializer>()
        where TSerializer : class, IMessageSerializer;
}
