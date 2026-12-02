namespace BuildingBlocks.Messaging;

/// <summary>Opções de uma publicação específica. Tudo é opcional.</summary>
public sealed class PublishOptions
{
    /// <summary>
    /// Chave da mensagem: no Kafka define a partição (ordenação por chave); no RabbitMQ é a routing key.
    /// Sobrescreve o <c>WithKey</c>/<c>WithRoutingKey</c> do registro.
    /// </summary>
    public string? Key { get; set; }

    /// <summary>Destino desta publicação (tópico no Kafka; exchange ou fila no RabbitMQ). Sobrescreve o registro.</summary>
    public string? Destination { get; set; }

    /// <summary>Id da mensagem. Padrão: um GUID novo.</summary>
    public string? MessageId { get; set; }

    /// <summary>Correlation id. Padrão: trace id da <c>Activity</c> atual ou o próprio <see cref="MessageId"/>.</summary>
    public string? CorrelationId { get; set; }

    /// <summary>Headers adicionais enviados com a mensagem.</summary>
    public IDictionary<string, string> Headers { get; } = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
}
