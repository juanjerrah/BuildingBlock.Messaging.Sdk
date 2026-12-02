using BuildingBlocks.Messaging.Consuming;
using BuildingBlocks.Messaging.Transport;
using Confluent.Kafka;

namespace BuildingBlocks.Messaging.Kafka;

/// <summary>Producer Kafka de um tipo de mensagem.</summary>
public sealed class KafkaProducerRegistration(Type messageType, string topic)
    : ProducerRegistration(messageType, typeof(KafkaTransport), topic);

/// <summary>Consumer Kafka de um tópico.</summary>
public sealed class KafkaConsumerDefinition
{
    internal KafkaConsumerDefinition(string topic, ConsumerPipeline pipeline)
    {
        Topic = topic;
        Pipeline = pipeline;
    }

    /// <summary>Tópico consumido.</summary>
    public string Topic { get; }

    /// <summary>Pipeline de processamento.</summary>
    public ConsumerPipeline Pipeline { get; }

    /// <summary>Consumer group específico; <c>null</c> usa o padrão.</summary>
    public string? GroupId { get; set; }

    /// <summary>Offset inicial específico; <c>null</c> usa o padrão.</summary>
    public AutoOffsetReset? AutoOffsetReset { get; set; }

    /// <summary>Tópico de dead-letter: <c>{topico}.dlt</c>.</summary>
    public string DeadLetterTopic => $"{Topic}.dlt";
}

/// <summary>Definição de um tópico para criação automática.</summary>
public sealed class KafkaTopicDefinition(string name)
{
    /// <summary>Nome do tópico.</summary>
    public string Name { get; } = name;

    /// <summary>Partições; <c>null</c> usa <c>TopicDefaults</c>.</summary>
    public int? Partitions { get; set; }

    /// <summary>Fator de replicação; <c>null</c> usa <c>TopicDefaults</c>.</summary>
    public short? ReplicationFactor { get; set; }

    /// <summary>Configurações do tópico (<c>retention.ms</c>, <c>cleanup.policy</c>...).</summary>
    public IDictionary<string, string> Configs { get; } = new Dictionary<string, string>(StringComparer.Ordinal);
}
