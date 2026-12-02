namespace BuildingBlocks.Messaging.Transport;

/// <summary>Contrato implementado pelos transportes (RabbitMQ, Kafka). Uso interno dos pacotes de transporte.</summary>
public interface IMessageTransport
{
    /// <summary>Nome do transporte (<c>rabbitmq</c>, <c>kafka</c>).</summary>
    string Name { get; }

    /// <summary>Envia uma mensagem já serializada e aguarda a confirmação do broker.</summary>
    Task SendAsync(OutgoingMessage message, CancellationToken cancellationToken);
}
