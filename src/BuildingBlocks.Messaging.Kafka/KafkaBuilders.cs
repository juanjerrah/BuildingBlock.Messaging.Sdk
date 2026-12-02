using BuildingBlocks.Messaging.Builders;
using BuildingBlocks.Messaging.Consuming;
using BuildingBlocks.Messaging.DependencyInjection;
using BuildingBlocks.Messaging.Kafka.Avro;
using BuildingBlocks.Messaging.Transport;
using Confluent.Kafka;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;

namespace BuildingBlocks.Messaging.Kafka;

/// <summary>Configura tópicos, producers e consumers do Kafka.</summary>
public sealed class KafkaBuilder
{
    private readonly IMessagingBuilder _messaging;
    private readonly HashSet<string> _subscriptions = new(StringComparer.Ordinal);

    internal KafkaBuilder(IMessagingBuilder messaging) => _messaging = messaging;

    /// <summary>Ajusta as configurações por código (aplicado depois do appsettings).</summary>
    public KafkaBuilder Configure(Action<KafkaSettings> configure)
    {
        _messaging.Services.Configure(configure);
        return this;
    }

    /// <summary>Define partições, replicação e configurações de um tópico criado automaticamente.</summary>
    public KafkaBuilder Topic(string name, Action<KafkaTopicBuilder>? configure = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(name);

        var definition = new KafkaTopicDefinition(name);
        configure?.Invoke(new KafkaTopicBuilder(definition));
        _messaging.Services.AddSingleton(definition);
        return this;
    }

    /// <summary>
    /// Registra um tipo de mensagem para publicação. Sem configuração, publica no tópico
    /// <c>{tipo-em-kebab-case}</c> (ex.: <c>OrderCreated</c> → <c>order-created</c>).
    /// </summary>
    public KafkaBuilder Produce<TMessage>(Action<KafkaProducerBuilder<TMessage>>? configure = null)
        where TMessage : class
    {
        var registration = new KafkaProducerRegistration(typeof(TMessage), MessageNaming.KebabCase(typeof(TMessage)));
        configure?.Invoke(new KafkaProducerBuilder<TMessage>(_messaging.Services, registration));
        _messaging.AddProducer(registration);
        return this;
    }

    /// <summary>Registra um consumer no tópico informado.</summary>
    public KafkaBuilder Consume<TMessage, THandler>(string topic, Action<KafkaConsumerBuilder>? configure = null)
        where TMessage : class
        where THandler : class, IMessageHandler<TMessage>
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(topic);

        var definition = new KafkaConsumerDefinition(topic, ConsumerPipeline.Create<TMessage, THandler>());
        configure?.Invoke(new KafkaConsumerBuilder(_messaging.Services, definition));

        if (!_subscriptions.Add($"{topic}|{definition.GroupId}"))
        {
            throw new InvalidOperationException($"O tópico '{topic}' já tem um consumer registrado no mesmo grupo.");
        }

        _messaging.Services.TryAddScoped<THandler>();
        _messaging.Services.AddSingleton(definition);
        return this;
    }
}

/// <summary>Opções de criação de um tópico.</summary>
public sealed class KafkaTopicBuilder
{
    private readonly KafkaTopicDefinition _definition;

    internal KafkaTopicBuilder(KafkaTopicDefinition definition) => _definition = definition;

    /// <summary>Número de partições (limite de paralelismo dos consumers).</summary>
    public KafkaTopicBuilder Partitions(int partitions)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(partitions, 1);
        _definition.Partitions = partitions;
        return this;
    }

    /// <summary>Fator de replicação.</summary>
    public KafkaTopicBuilder ReplicationFactor(short replicationFactor)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(replicationFactor, (short)1);
        _definition.ReplicationFactor = replicationFactor;
        return this;
    }

    /// <summary>Tempo de retenção das mensagens (<c>retention.ms</c>).</summary>
    public KafkaTopicBuilder Retention(TimeSpan retention) =>
        Config("retention.ms", ((long)retention.TotalMilliseconds).ToString(System.Globalization.CultureInfo.InvariantCulture));

    /// <summary>Tópico compactado: mantém só a última mensagem por chave (<c>cleanup.policy=compact</c>).</summary>
    public KafkaTopicBuilder Compacted() => Config("cleanup.policy", "compact");

    /// <summary>Qualquer configuração de tópico do Kafka.</summary>
    public KafkaTopicBuilder Config(string name, string value)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        ArgumentNullException.ThrowIfNull(value);
        _definition.Configs[name] = value;
        return this;
    }
}

/// <summary>Opções de um producer Kafka.</summary>
public sealed class KafkaProducerBuilder<TMessage> : ProducerBuilderBase<KafkaProducerBuilder<TMessage>, TMessage>
    where TMessage : class
{
    internal KafkaProducerBuilder(IServiceCollection services, KafkaProducerRegistration registration)
        : base(services, registration)
    {
    }

    /// <summary>Tópico de destino.</summary>
    public KafkaProducerBuilder<TMessage> ToTopic(string topic)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(topic);
        Registration.Destination = topic;
        return this;
    }

    /// <summary>Serializa em Avro com o Schema Registry (<c>Messaging:Kafka:SchemaRegistry</c>).</summary>
    public KafkaProducerBuilder<TMessage> UseAvro()
    {
        AvroMessageSerializer.EnsureSupported(typeof(TMessage));
        KafkaAvroRegistration.Register(Services);
        Registration.SerializerFactory = sp => sp.GetRequiredService<AvroMessageSerializer>();
        return this;
    }
}

/// <summary>Opções de um consumer Kafka.</summary>
public sealed class KafkaConsumerBuilder : ConsumerBuilderBase<KafkaConsumerBuilder>
{
    private readonly KafkaConsumerDefinition _definition;

    internal KafkaConsumerBuilder(IServiceCollection services, KafkaConsumerDefinition definition)
        : base(services, definition.Pipeline) => _definition = definition;

    /// <summary>Consumer group deste consumer (sobrescreve <c>Consumer:GroupId</c>).</summary>
    public KafkaConsumerBuilder GroupId(string groupId)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(groupId);
        _definition.GroupId = groupId;
        return this;
    }

    /// <summary>Onde começar quando o grupo ainda não tem offset (<c>Earliest</c> ou <c>Latest</c>).</summary>
    public KafkaConsumerBuilder StartFrom(AutoOffsetReset offsetReset)
    {
        _definition.AutoOffsetReset = offsetReset;
        return this;
    }

    /// <summary>Desserializa em Avro com o Schema Registry.</summary>
    public KafkaConsumerBuilder UseAvro()
    {
        AvroMessageSerializer.EnsureSupported(_definition.Pipeline.MessageType);
        KafkaAvroRegistration.Register(Services);
        Pipeline.SerializerFactory = sp => sp.GetRequiredService<AvroMessageSerializer>();
        return this;
    }
}
