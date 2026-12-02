using System.Collections.Concurrent;
using Avro.Generic;
using Avro.Specific;
using BuildingBlocks.Messaging.Serialization;
using Confluent.Kafka;
using Confluent.SchemaRegistry;
using Confluent.SchemaRegistry.Serdes;
using Microsoft.Extensions.Options;

namespace BuildingBlocks.Messaging.Kafka.Avro;

/// <summary>
/// Serializer Avro no formato do Confluent Schema Registry (magic byte + schema id + payload).
/// Os tipos devem ser classes geradas pelo <c>avrogen</c> (<see cref="ISpecificRecord"/>) ou <see cref="GenericRecord"/>.
/// </summary>
public sealed class AvroMessageSerializer : IMessageSerializer
{
    private readonly ISchemaRegistryClient _schemaRegistry;
    private readonly AvroSerializerConfig _serializerConfig;
    private readonly ConcurrentDictionary<Type, object> _serializers = new();
    private readonly ConcurrentDictionary<Type, object> _deserializers = new();

    /// <summary>Cria o serializer.</summary>
    public AvroMessageSerializer(ISchemaRegistryClient schemaRegistry, IOptions<KafkaSettings> settings)
    {
        ArgumentNullException.ThrowIfNull(schemaRegistry);
        ArgumentNullException.ThrowIfNull(settings);

        var registry = settings.Value.SchemaRegistry;
        _schemaRegistry = schemaRegistry;
        _serializerConfig = new AvroSerializerConfig
        {
            AutoRegisterSchemas = registry.AutoRegisterSchemas,
            UseLatestVersion = registry.UseLatestVersion,
            SubjectNameStrategy = registry.SubjectNameStrategy,
        };
    }

    /// <inheritdoc />
    public string ContentType => "application/vnd.confluent.avro";

    /// <inheritdoc />
    public async ValueTask<byte[]> SerializeAsync<T>(T message, MessageSerializationContext context, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(context);

        var serializer = (IAsyncSerializer<T>)_serializers.GetOrAdd(typeof(T), _ => new AvroSerializer<T>(_schemaRegistry, _serializerConfig));
        return await serializer
            .SerializeAsync(message, new SerializationContext(MessageComponentType.Value, context.Destination))
            .ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async ValueTask<T?> DeserializeAsync<T>(ReadOnlyMemory<byte> data, MessageSerializationContext context, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(context);

        var deserializer = (IAsyncDeserializer<T>)_deserializers.GetOrAdd(typeof(T), _ => new AvroDeserializer<T>(_schemaRegistry));
        return await deserializer
            .DeserializeAsync(data, data.IsEmpty, new SerializationContext(MessageComponentType.Value, context.Destination))
            .ConfigureAwait(false);
    }

    internal static void EnsureSupported(Type messageType)
    {
        if (!typeof(ISpecificRecord).IsAssignableFrom(messageType) && messageType != typeof(GenericRecord))
        {
            throw new InvalidOperationException(
                $"UseAvro() exige que '{messageType.Name}' implemente Avro.Specific.ISpecificRecord (classe gerada pelo avrogen a partir do .avsc) ou seja GenericRecord.");
        }
    }
}
