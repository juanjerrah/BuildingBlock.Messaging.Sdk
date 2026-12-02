namespace BuildingBlocks.Messaging;

/// <summary>
/// Publica mensagens no transporte configurado para cada tipo (RabbitMQ ou Kafka).
/// O destino, a chave e a serialização vêm do registro feito com <c>Produce&lt;T&gt;()</c>.
/// </summary>
public interface IMessageProducer
{
    /// <summary>Publica uma mensagem usando a configuração registrada para <typeparamref name="TMessage"/>.</summary>
    Task PublishAsync<TMessage>(TMessage message, CancellationToken cancellationToken = default)
        where TMessage : class;

    /// <summary>Publica uma mensagem sobrescrevendo chave, destino, ids ou headers.</summary>
    Task PublishAsync<TMessage>(TMessage message, PublishOptions? options, CancellationToken cancellationToken = default)
        where TMessage : class;

    /// <summary>Publica várias mensagens do mesmo tipo em paralelo e aguarda a confirmação de todas.</summary>
    Task PublishBatchAsync<TMessage>(IEnumerable<TMessage> messages, CancellationToken cancellationToken = default)
        where TMessage : class;
}
