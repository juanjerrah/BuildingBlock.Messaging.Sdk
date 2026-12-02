using BuildingBlocks.Messaging.Configuration;
using BuildingBlocks.Messaging.Serialization;
using BuildingBlocks.Messaging.Transport;
using Microsoft.Extensions.DependencyInjection;

namespace BuildingBlocks.Messaging.Consuming;

/// <summary>
/// Configuração de processamento de um consumer (handler, retry, dead-letter, serializer).
/// Os transportes guardam uma instância por fila/tópico e chamam <see cref="ProcessAsync"/> a cada mensagem.
/// </summary>
public abstract class ConsumerPipeline
{
    private IMessageSerializer? _serializer;

    private protected ConsumerPipeline(Type messageType, Type handlerType)
    {
        MessageType = messageType;
        HandlerType = handlerType;
    }

    /// <summary>Tipo da mensagem.</summary>
    public Type MessageType { get; }

    /// <summary>Tipo do handler.</summary>
    public Type HandlerType { get; }

    /// <summary>Retry específico; <c>null</c> usa o <c>Messaging:Retry</c> global.</summary>
    public RetrySettings? Retry { get; set; }

    /// <summary>Envia para a dead-letter após esgotar as tentativas. Padrão: <c>true</c>.</summary>
    public bool DeadLetterEnabled { get; set; } = true;

    /// <summary>Mensagens processadas em paralelo; <c>null</c> usa o padrão do transporte.</summary>
    public int? Concurrency { get; set; }

    /// <summary>Fábrica do serializer; <c>null</c> usa o padrão (JSON).</summary>
    public Func<IServiceProvider, IMessageSerializer>? SerializerFactory { get; set; }

    internal HashSet<Type> NonRetryableExceptions { get; } = [];

    /// <summary>Cria o pipeline para o par mensagem/handler.</summary>
    public static ConsumerPipeline Create<TMessage, THandler>()
        where TMessage : class
        where THandler : class, IMessageHandler<TMessage> =>
        new ConsumerPipeline<TMessage, THandler>();

    /// <summary>Processa uma mensagem recebida (desserialização, handler, retry).</summary>
    public abstract Task<ProcessResult> ProcessAsync(MessageDispatcher dispatcher, IncomingMessage message, CancellationToken cancellationToken);

    internal bool IsRetryable(Exception exception) =>
        !NonRetryableExceptions.Any(type => type.IsInstanceOfType(exception));

    internal IMessageSerializer ResolveSerializer(IServiceProvider services) =>
        _serializer ??= SerializerFactory?.Invoke(services) ?? services.GetRequiredService<IMessageSerializer>();
}

internal sealed class ConsumerPipeline<TMessage, THandler>() : ConsumerPipeline(typeof(TMessage), typeof(THandler))
    where TMessage : class
    where THandler : class, IMessageHandler<TMessage>
{
    public override Task<ProcessResult> ProcessAsync(MessageDispatcher dispatcher, IncomingMessage message, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(dispatcher);
        return dispatcher.DispatchAsync<TMessage, THandler>(this, message, cancellationToken);
    }
}
