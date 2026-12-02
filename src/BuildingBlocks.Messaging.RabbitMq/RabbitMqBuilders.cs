using BuildingBlocks.Messaging.Builders;
using BuildingBlocks.Messaging.Consuming;
using BuildingBlocks.Messaging.DependencyInjection;
using BuildingBlocks.Messaging.Transport;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;

namespace BuildingBlocks.Messaging.RabbitMq;

/// <summary>Configura producers, consumers e topologia do RabbitMQ.</summary>
public sealed class RabbitMqBuilder
{
    private readonly IMessagingBuilder _messaging;
    private readonly HashSet<string> _queues = new(StringComparer.Ordinal);

    internal RabbitMqBuilder(IMessagingBuilder messaging) => _messaging = messaging;

    /// <summary>Ajusta as configurações de conexão por código (aplicado depois do appsettings).</summary>
    public RabbitMqBuilder Configure(Action<RabbitMqSettings> configure)
    {
        _messaging.Services.Configure(configure);
        return this;
    }

    /// <summary>
    /// Registra um tipo de mensagem para publicação. Sem configuração, publica na exchange
    /// <c>{tipo-em-kebab-case}</c> (ex.: <c>OrderCreated</c> → <c>order-created</c>).
    /// </summary>
    public RabbitMqBuilder Produce<TMessage>(Action<RabbitMqProducerBuilder<TMessage>>? configure = null)
        where TMessage : class
    {
        var registration = new RabbitMqProducerRegistration(typeof(TMessage), MessageNaming.KebabCase(typeof(TMessage)));
        configure?.Invoke(new RabbitMqProducerBuilder<TMessage>(_messaging.Services, registration));
        _messaging.AddProducer(registration);
        return this;
    }

    /// <summary>
    /// Registra um consumer na fila <paramref name="queue"/>. Sem <c>Bind</c>, a fila é ligada à exchange
    /// padrão do tipo (<c>{tipo-em-kebab-case}</c>) com routing key <c>#</c>.
    /// </summary>
    public RabbitMqBuilder Consume<TMessage, THandler>(string queue, Action<RabbitMqConsumerBuilder>? configure = null)
        where TMessage : class
        where THandler : class, IMessageHandler<TMessage>
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(queue);
        if (!_queues.Add(queue))
        {
            throw new InvalidOperationException($"A fila '{queue}' já tem um consumer registrado.");
        }

        var definition = new RabbitMqConsumerDefinition(queue, ConsumerPipeline.Create<TMessage, THandler>());
        configure?.Invoke(new RabbitMqConsumerBuilder(_messaging.Services, definition));

        if (definition.Bindings.Count == 0 && definition.UseDefaultBinding)
        {
            definition.Bindings.Add(new RabbitMqBinding(MessageNaming.KebabCase(typeof(TMessage)), "#", null));
        }

        _messaging.Services.TryAddScoped<THandler>();
        _messaging.Services.AddSingleton(definition);
        return this;
    }

    /// <summary>Declara uma exchange adicional na inicialização.</summary>
    public RabbitMqBuilder DeclareExchange(string name, string? type = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        _messaging.Services.AddSingleton(new RabbitMqExchangeDefinition(name, type));
        return this;
    }
}

/// <summary>Opções de um producer RabbitMQ.</summary>
public sealed class RabbitMqProducerBuilder<TMessage> : ProducerBuilderBase<RabbitMqProducerBuilder<TMessage>, TMessage>
    where TMessage : class
{
    private readonly RabbitMqProducerRegistration _registration;

    internal RabbitMqProducerBuilder(IServiceCollection services, RabbitMqProducerRegistration registration)
        : base(services, registration) => _registration = registration;

    /// <summary>Publica na exchange informada (eventos / pub-sub).</summary>
    public RabbitMqProducerBuilder<TMessage> ToExchange(string exchange, string? exchangeType = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(exchange);
        _registration.Destination = exchange;
        _registration.ExchangeType = exchangeType;
        _registration.IsQueue = false;
        return this;
    }

    /// <summary>Envia direto para a fila informada (comandos ponto a ponto). A fila precisa existir.</summary>
    public RabbitMqProducerBuilder<TMessage> ToQueue(string queue)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(queue);
        _registration.Destination = queue;
        _registration.IsQueue = true;
        return this;
    }

    /// <summary>Routing key fixa. Para uma routing key por mensagem, use <c>WithKey</c>.</summary>
    public RabbitMqProducerBuilder<TMessage> WithRoutingKey(string routingKey)
    {
        ArgumentNullException.ThrowIfNull(routingKey);
        _registration.RoutingKey = routingKey;
        return this;
    }
}

/// <summary>Opções de um consumer RabbitMQ.</summary>
public sealed class RabbitMqConsumerBuilder : ConsumerBuilderBase<RabbitMqConsumerBuilder>
{
    private readonly RabbitMqConsumerDefinition _definition;

    internal RabbitMqConsumerBuilder(IServiceCollection services, RabbitMqConsumerDefinition definition)
        : base(services, definition.Pipeline) => _definition = definition;

    /// <summary>Liga a fila a uma exchange. Pode ser chamado várias vezes.</summary>
    public RabbitMqConsumerBuilder Bind(string exchange, string routingKey = "#", string? exchangeType = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(exchange);
        ArgumentNullException.ThrowIfNull(routingKey);
        _definition.Bindings.Add(new RabbitMqBinding(exchange, routingKey, exchangeType));
        return this;
    }

    /// <summary>Não cria binding: a fila recebe só o que for enviado direto para ela (<c>ToQueue</c>).</summary>
    public RabbitMqConsumerBuilder WithoutBinding()
    {
        _definition.UseDefaultBinding = false;
        _definition.Bindings.Clear();
        return this;
    }

    /// <summary>Prefetch desta fila (sobrescreve <c>PrefetchCount</c>).</summary>
    public RabbitMqConsumerBuilder Prefetch(ushort count)
    {
        ArgumentOutOfRangeException.ThrowIfZero(count);
        _definition.Prefetch = count;
        return this;
    }

    /// <summary>Tipo desta fila (sobrescreve <c>QueueType</c>).</summary>
    public RabbitMqConsumerBuilder QueueType(RabbitMqQueueType queueType)
    {
        _definition.QueueType = queueType;
        return this;
    }

    /// <summary>Argumento extra da fila, como <c>x-message-ttl</c> ou <c>x-max-length</c>.</summary>
    public RabbitMqConsumerBuilder QueueArgument(string name, object value)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        _definition.QueueArguments[name] = value;
        return this;
    }
}
