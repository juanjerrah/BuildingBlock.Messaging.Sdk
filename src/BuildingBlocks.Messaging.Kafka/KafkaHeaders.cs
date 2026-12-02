using System.Text;
using Confluent.Kafka;

namespace BuildingBlocks.Messaging.Kafka;

/// <summary>Conversão entre os headers padronizados e os headers do Kafka (UTF-8).</summary>
internal static class KafkaHeaders
{
    public static Headers Create(IReadOnlyDictionary<string, string> headers)
    {
        var kafkaHeaders = new Headers();
        foreach (var (name, value) in headers)
        {
            kafkaHeaders.Add(name, Encoding.UTF8.GetBytes(value));
        }

        return kafkaHeaders;
    }

    public static Dictionary<string, string> Read(Headers? headers)
    {
        var result = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        if (headers is null)
        {
            return result;
        }

        foreach (var header in headers)
        {
            var bytes = header.GetValueBytes();
            result[header.Key] = bytes is null ? string.Empty : Encoding.UTF8.GetString(bytes);
        }

        return result;
    }
}
