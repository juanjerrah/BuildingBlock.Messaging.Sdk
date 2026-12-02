namespace BuildingBlocks.Messaging.Transport;

/// <summary>Mensagem recebida do broker, ainda serializada.</summary>
public sealed class IncomingMessage
{
    /// <summary>Corpo recebido.</summary>
    public required ReadOnlyMemory<byte> Body { get; init; }

    /// <summary>Headers recebidos, case-insensitive.</summary>
    public required IReadOnlyDictionary<string, string> Headers { get; init; }

    /// <summary>Chave (Kafka) ou routing key (RabbitMQ).</summary>
    public string? Key { get; init; }

    /// <summary>Fila ou tópico de origem.</summary>
    public required string Source { get; init; }

    /// <summary>Nome do transporte.</summary>
    public required string Transport { get; init; }

    /// <summary>Timestamp informado pelo broker/produtor.</summary>
    public DateTimeOffset? Timestamp { get; init; }
}
