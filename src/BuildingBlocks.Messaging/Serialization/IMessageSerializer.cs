namespace BuildingBlocks.Messaging.Serialization;

/// <summary>Serializa o corpo das mensagens. A implementação padrão é JSON (System.Text.Json).</summary>
public interface IMessageSerializer
{
    /// <summary>Valor enviado no header <c>content-type</c>.</summary>
    string ContentType { get; }

    /// <summary>Serializa a mensagem.</summary>
    ValueTask<byte[]> SerializeAsync<T>(T message, MessageSerializationContext context, CancellationToken cancellationToken = default);

    /// <summary>Desserializa a mensagem.</summary>
    ValueTask<T?> DeserializeAsync<T>(ReadOnlyMemory<byte> data, MessageSerializationContext context, CancellationToken cancellationToken = default);
}

/// <summary>Contexto da serialização.</summary>
/// <param name="Destination">Tópico, exchange ou fila da mensagem.</param>
/// <param name="Headers">Headers da mensagem.</param>
public sealed record MessageSerializationContext(string Destination, IReadOnlyDictionary<string, string> Headers);
