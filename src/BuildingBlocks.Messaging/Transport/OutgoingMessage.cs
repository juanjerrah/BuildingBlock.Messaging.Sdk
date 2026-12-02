namespace BuildingBlocks.Messaging.Transport;

/// <summary>Mensagem serializada, pronta para o transporte.</summary>
public sealed class OutgoingMessage
{
    /// <summary>Corpo serializado.</summary>
    public required byte[] Body { get; init; }

    /// <summary>Destino resolvido (tópico, exchange ou fila).</summary>
    public required string Destination { get; init; }

    /// <summary>Chave (Kafka) ou routing key (RabbitMQ).</summary>
    public string? Key { get; init; }

    /// <summary>Headers padronizados + customizados.</summary>
    public required IReadOnlyDictionary<string, string> Headers { get; init; }

    /// <summary>Registro do producer que originou a mensagem.</summary>
    public required ProducerRegistration Registration { get; init; }

    /// <summary>Atalho para o header <c>message-id</c>.</summary>
    public string MessageId => Headers[MessageHeaders.MessageId];
}
