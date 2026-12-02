namespace BuildingBlocks.Messaging;

/// <summary>Mensagem recebida e seus metadados.</summary>
public sealed class MessageContext<TMessage>
    where TMessage : class
{
    /// <summary>Conteúdo desserializado.</summary>
    public required TMessage Message { get; init; }

    /// <summary>Id da mensagem (header <c>message-id</c>).</summary>
    public required string MessageId { get; init; }

    /// <summary>Correlation id (header <c>correlation-id</c>).</summary>
    public string? CorrelationId { get; init; }

    /// <summary>Chave da mensagem (Kafka) ou routing key (RabbitMQ).</summary>
    public string? Key { get; init; }

    /// <summary>Origem: nome da fila (RabbitMQ) ou do tópico (Kafka).</summary>
    public required string Source { get; init; }

    /// <summary>Transporte: <c>rabbitmq</c> ou <c>kafka</c>.</summary>
    public required string Transport { get; init; }

    /// <summary>Momento em que a mensagem foi produzida, quando informado.</summary>
    public DateTimeOffset? Timestamp { get; init; }

    /// <summary>Tentativa atual de processamento (começa em 1).</summary>
    public int Attempt { get; init; } = 1;

    /// <summary>Todos os headers recebidos, case-insensitive.</summary>
    public IReadOnlyDictionary<string, string> Headers { get; init; } = new Dictionary<string, string>();
}
