using BuildingBlocks.Messaging.Transport;
using Confluent.Kafka;
using Microsoft.Extensions.Logging;

namespace BuildingBlocks.Messaging.Kafka;

/// <summary>Producer Kafka único e compartilhado (thread-safe) por aplicação.</summary>
internal sealed partial class KafkaTransport : IMessageTransport, IDisposable
{
    public const string TransportName = "kafka";

    private readonly Lazy<IProducer<string?, byte[]>> _producer;
    private readonly ILogger<KafkaTransport> _logger;

    public KafkaTransport(KafkaClientConfigFactory configFactory, ILogger<KafkaTransport> logger)
    {
        _logger = logger;
        _producer = new Lazy<IProducer<string?, byte[]>>(() =>
            new ProducerBuilder<string?, byte[]>(configFactory.CreateProducerConfig())
                .SetErrorHandler((_, error) => LogClientError(_logger, error.Code, error.Reason))
                .Build());
    }

    public string Name => TransportName;

    public Task SendAsync(OutgoingMessage message, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(message);
        return ProduceAsync(message.Destination, message.Key, message.Body, message.Headers, cancellationToken);
    }

    internal async Task ProduceAsync(
        string topic, string? key, byte[] value, IReadOnlyDictionary<string, string> headers, CancellationToken cancellationToken)
    {
        var message = new Message<string?, byte[]>
        {
            Key = key,
            Value = value,
            Headers = KafkaHeaders.Create(headers),
        };

        // Aguarda o ack do broker (acks=all por padrão): ao retornar, a mensagem está persistida.
        await _producer.Value.ProduceAsync(topic, message, cancellationToken).ConfigureAwait(false);
    }

    public void Dispose()
    {
        if (_producer.IsValueCreated)
        {
            _producer.Value.Flush(TimeSpan.FromSeconds(10));
            _producer.Value.Dispose();
        }
    }

    [LoggerMessage(EventId = 4001, Level = LogLevel.Warning, Message = "Kafka producer: {Code} {Reason}")]
    private static partial void LogClientError(ILogger logger, ErrorCode code, string reason);
}
