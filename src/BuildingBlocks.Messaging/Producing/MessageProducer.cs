using System.Diagnostics;
using System.Globalization;
using BuildingBlocks.Messaging.Configuration;
using BuildingBlocks.Messaging.Diagnostics;
using BuildingBlocks.Messaging.Serialization;
using BuildingBlocks.Messaging.Transport;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;

namespace BuildingBlocks.Messaging.Producing;

internal sealed class MessageProducer(
    IServiceProvider services,
    ProducerRegistry registry,
    IOptions<MessagingSettings> settings,
    TimeProvider timeProvider) : IMessageProducer
{
    public Task PublishAsync<TMessage>(TMessage message, CancellationToken cancellationToken = default)
        where TMessage : class =>
        PublishAsync(message, null, cancellationToken);

    public async Task PublishAsync<TMessage>(TMessage message, PublishOptions? options, CancellationToken cancellationToken = default)
        where TMessage : class
    {
        ArgumentNullException.ThrowIfNull(message);

        var registration = registry.Get(typeof(TMessage));
        var transport = (IMessageTransport)services.GetRequiredService(registration.TransportType);
        var destination = options?.Destination ?? registration.Destination;

        using var activity = MessagingTelemetry.StartPublish(destination, transport.Name);

        var headers = BuildHeaders<TMessage>(options, activity);
        var serializer = registration.ResolveSerializer(services);
        headers[MessageHeaders.ContentType] = serializer.ContentType;

        var body = await serializer
            .SerializeAsync(message, new MessageSerializationContext(destination, headers), cancellationToken)
            .ConfigureAwait(false);

        var outgoing = new OutgoingMessage
        {
            Body = body,
            Destination = destination,
            Key = options?.Key ?? registration.KeySelector?.Invoke(message),
            Headers = headers,
            Registration = registration,
        };

        await transport.SendAsync(outgoing, cancellationToken).ConfigureAwait(false);
    }

    public Task PublishBatchAsync<TMessage>(IEnumerable<TMessage> messages, CancellationToken cancellationToken = default)
        where TMessage : class
    {
        ArgumentNullException.ThrowIfNull(messages);
        return Task.WhenAll(messages.Select(message => PublishAsync(message, null, cancellationToken)));
    }

    private Dictionary<string, string> BuildHeaders<TMessage>(PublishOptions? options, Activity? activity)
    {
        var headers = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        if (options is not null)
        {
            foreach (var (name, value) in options.Headers)
            {
                headers[name] = value;
            }
        }

        var messageId = options?.MessageId ?? Guid.NewGuid().ToString("N");
        var current = activity ?? Activity.Current;
        var traceId = current?.IdFormat == ActivityIdFormat.W3C ? current.TraceId.ToHexString() : current?.RootId;

        headers[MessageHeaders.MessageId] = messageId;
        headers[MessageHeaders.CorrelationId] = options?.CorrelationId ?? traceId ?? messageId;
        headers[MessageHeaders.MessageType] = MessageNaming.MessageTypeName(typeof(TMessage));
        headers[MessageHeaders.ProducedAt] = timeProvider.GetUtcNow().ToString("O", CultureInfo.InvariantCulture);
        headers[MessageHeaders.Producer] = settings.Value.ServiceName ?? "unknown";

        MessagingTelemetry.Inject(activity, headers);
        return headers;
    }
}
