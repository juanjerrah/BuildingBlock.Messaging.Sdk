using BuildingBlocks.Messaging.Consuming;
using BuildingBlocks.Messaging.Transport;

namespace BuildingBlocks.Messaging.RabbitMq;

/// <summary>Producer RabbitMQ: publica numa exchange (eventos) ou direto numa fila (comandos).</summary>
public sealed class RabbitMqProducerRegistration(Type messageType, string destination)
    : ProducerRegistration(messageType, typeof(RabbitMqTransport), destination)
{
    /// <summary><c>true</c> quando o destino é uma fila (exchange padrão + routing key = fila).</summary>
    public bool IsQueue { get; set; }

    /// <summary>Tipo da exchange; <c>null</c> usa <c>Messaging:RabbitMq:ExchangeType</c>.</summary>
    public string? ExchangeType { get; set; }

    /// <summary>Routing key fixa; <c>null</c> = vazia (ou a chave calculada por <c>WithKey</c>).</summary>
    public string? RoutingKey { get; set; }
}

/// <summary>Consumer RabbitMQ de uma fila.</summary>
public sealed class RabbitMqConsumerDefinition
{
    internal RabbitMqConsumerDefinition(string queue, ConsumerPipeline pipeline)
    {
        Queue = queue;
        Pipeline = pipeline;
    }

    /// <summary>Nome da fila.</summary>
    public string Queue { get; }

    /// <summary>Pipeline de processamento.</summary>
    public ConsumerPipeline Pipeline { get; }

    /// <summary>Bindings da fila.</summary>
    public IList<RabbitMqBinding> Bindings { get; } = [];

    /// <summary>Cria o binding padrão quando nenhum foi informado.</summary>
    public bool UseDefaultBinding { get; set; } = true;

    /// <summary>Prefetch específico.</summary>
    public ushort? Prefetch { get; set; }

    /// <summary>Tipo de fila específico.</summary>
    public RabbitMqQueueType? QueueType { get; set; }

    /// <summary>Argumentos extras da fila (<c>x-message-ttl</c>, <c>x-max-length</c>...).</summary>
    public IDictionary<string, object?> QueueArguments { get; } = new Dictionary<string, object?>();

    /// <summary>Exchange de dead-letter: <c>{fila}.dlx</c>.</summary>
    public string DeadLetterExchange => $"{Queue}.dlx";

    /// <summary>Fila de dead-letter: <c>{fila}.dlq</c>.</summary>
    public string DeadLetterQueue => $"{Queue}.dlq";
}

/// <summary>Binding de uma fila a uma exchange.</summary>
/// <param name="Exchange">Exchange de origem.</param>
/// <param name="RoutingKey">Padrão de routing key (<c>#</c> = todas).</param>
/// <param name="ExchangeType">Tipo da exchange; <c>null</c> usa o padrão.</param>
public sealed record RabbitMqBinding(string Exchange, string RoutingKey, string? ExchangeType);

/// <summary>Exchange declarada explicitamente com <c>DeclareExchange</c>.</summary>
/// <param name="Name">Nome.</param>
/// <param name="Type">Tipo.</param>
public sealed record RabbitMqExchangeDefinition(string Name, string? Type);
