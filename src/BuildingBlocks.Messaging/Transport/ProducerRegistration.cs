using BuildingBlocks.Messaging.Serialization;
using Microsoft.Extensions.DependencyInjection;

namespace BuildingBlocks.Messaging.Transport;

/// <summary>
/// Registro de um tipo de mensagem produzido por um transporte. Os pacotes de transporte
/// herdam desta classe para guardar dados próprios (exchange, routing key etc.).
/// </summary>
public abstract class ProducerRegistration
{
    private IMessageSerializer? _serializer;

    /// <summary>Cria o registro.</summary>
    protected ProducerRegistration(Type messageType, Type transportType, string destination)
    {
        ArgumentNullException.ThrowIfNull(messageType);
        ArgumentNullException.ThrowIfNull(transportType);
        ArgumentException.ThrowIfNullOrWhiteSpace(destination);

        MessageType = messageType;
        TransportType = transportType;
        Destination = destination;
    }

    /// <summary>Tipo da mensagem.</summary>
    public Type MessageType { get; }

    /// <summary>Tipo do serviço <see cref="IMessageTransport"/> que envia esta mensagem.</summary>
    public Type TransportType { get; }

    /// <summary>Destino padrão.</summary>
    public string Destination { get; set; }

    /// <summary>Calcula a chave a partir da mensagem.</summary>
    public Func<object, string?>? KeySelector { get; set; }

    /// <summary>Fábrica do serializer; <c>null</c> usa o serializer padrão (JSON).</summary>
    public Func<IServiceProvider, IMessageSerializer>? SerializerFactory { get; set; }

    internal IMessageSerializer ResolveSerializer(IServiceProvider services) =>
        _serializer ??= SerializerFactory?.Invoke(services) ?? services.GetRequiredService<IMessageSerializer>();
}
