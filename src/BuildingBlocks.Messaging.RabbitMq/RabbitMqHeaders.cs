using System.Globalization;
using System.Text;
using RabbitMQ.Client;

namespace BuildingBlocks.Messaging.RabbitMq;

/// <summary>Conversão entre os headers padronizados e as propriedades AMQP.</summary>
internal static class RabbitMqHeaders
{
    public static BasicProperties CreateProperties(IReadOnlyDictionary<string, string> headers)
    {
        var amqpHeaders = new Dictionary<string, object?>(headers.Count);
        foreach (var (name, value) in headers)
        {
            amqpHeaders[name] = value;
        }

        return new BasicProperties
        {
            Persistent = true,
            Headers = amqpHeaders,
            MessageId = headers.GetValueOrDefault(MessageHeaders.MessageId),
            CorrelationId = headers.GetValueOrDefault(MessageHeaders.CorrelationId),
            ContentType = headers.GetValueOrDefault(MessageHeaders.ContentType),
            Type = headers.GetValueOrDefault(MessageHeaders.MessageType),
            AppId = headers.GetValueOrDefault(MessageHeaders.Producer),
            Timestamp = new AmqpTimestamp(DateTimeOffset.UtcNow.ToUnixTimeSeconds()),
        };
    }

    public static Dictionary<string, string> Read(IReadOnlyBasicProperties properties)
    {
        var headers = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);

        if (properties.Headers is not null)
        {
            foreach (var (name, value) in properties.Headers)
            {
                var text = value switch
                {
                    byte[] bytes => Encoding.UTF8.GetString(bytes),
                    string s => s,
                    IConvertible convertible => convertible.ToString(CultureInfo.InvariantCulture),
                    _ => null,
                };

                if (text is not null)
                {
                    headers[name] = text;
                }
            }
        }

        // Mensagens produzidas por outros sistemas: usa as propriedades AMQP nativas.
        AddIfMissing(headers, MessageHeaders.MessageId, properties.MessageId);
        AddIfMissing(headers, MessageHeaders.CorrelationId, properties.CorrelationId);
        AddIfMissing(headers, MessageHeaders.ContentType, properties.ContentType);
        AddIfMissing(headers, MessageHeaders.MessageType, properties.Type);
        AddIfMissing(headers, MessageHeaders.Producer, properties.AppId);

        return headers;
    }

    public static DateTimeOffset? ReadTimestamp(IReadOnlyBasicProperties properties, IReadOnlyDictionary<string, string> headers)
    {
        if (headers.TryGetValue(MessageHeaders.ProducedAt, out var producedAt)
            && DateTimeOffset.TryParse(producedAt, CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind, out var parsed))
        {
            return parsed;
        }

        return properties.Timestamp.UnixTime > 0 ? DateTimeOffset.FromUnixTimeSeconds(properties.Timestamp.UnixTime) : null;
    }

    private static void AddIfMissing(Dictionary<string, string> headers, string name, string? value)
    {
        if (!string.IsNullOrEmpty(value))
        {
            headers.TryAdd(name, value);
        }
    }
}
