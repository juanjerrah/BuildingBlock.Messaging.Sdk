using System.Text.Json;

namespace BuildingBlocks.Messaging.Serialization;

/// <summary>Serializer JSON padrão (camelCase, leitura case-insensitive).</summary>
public sealed class JsonMessageSerializer : IMessageSerializer
{
    /// <summary>Cria o serializer com <see cref="JsonSerializerDefaults.Web"/>.</summary>
    public JsonMessageSerializer()
        : this(new JsonSerializerOptions(JsonSerializerDefaults.Web))
    {
    }

    /// <summary>Cria o serializer com as opções informadas.</summary>
    public JsonMessageSerializer(JsonSerializerOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        Options = options;
    }

    /// <summary>Opções em uso.</summary>
    public JsonSerializerOptions Options { get; }

    /// <inheritdoc />
    public string ContentType => "application/json";

    /// <inheritdoc />
    public ValueTask<byte[]> SerializeAsync<T>(T message, MessageSerializationContext context, CancellationToken cancellationToken = default) =>
        ValueTask.FromResult(JsonSerializer.SerializeToUtf8Bytes(message, Options));

    /// <inheritdoc />
    public ValueTask<T?> DeserializeAsync<T>(ReadOnlyMemory<byte> data, MessageSerializationContext context, CancellationToken cancellationToken = default) =>
        ValueTask.FromResult(JsonSerializer.Deserialize<T>(data.Span, Options));
}
