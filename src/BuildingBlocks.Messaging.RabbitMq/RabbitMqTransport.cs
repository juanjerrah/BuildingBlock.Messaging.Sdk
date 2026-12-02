using System.Collections.Concurrent;
using BuildingBlocks.Messaging.Transport;
using Microsoft.Extensions.Options;
using RabbitMQ.Client;

namespace BuildingBlocks.Messaging.RabbitMq;

/// <summary>Publica no RabbitMQ usando um pool de canais com publisher confirms.</summary>
internal sealed class RabbitMqTransport : IMessageTransport, IAsyncDisposable, IDisposable
{
    public const string TransportName = "rabbitmq";

    private readonly RabbitMqConnectionProvider _connections;
    private readonly ConcurrentBag<IChannel> _pool = [];
    private readonly SemaphoreSlim _slots;

    public RabbitMqTransport(RabbitMqConnectionProvider connections, IOptions<RabbitMqSettings> settings)
    {
        _connections = connections;
        _slots = new SemaphoreSlim(Math.Max(1, settings.Value.PublisherChannelPoolSize));
    }

    public string Name => TransportName;

    public Task SendAsync(OutgoingMessage message, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(message);

        var registration = (RabbitMqProducerRegistration)message.Registration;
        var properties = RabbitMqHeaders.CreateProperties(message.Headers);

        // Fila: exchange padrão ("") + routing key = nome da fila; mandatory acusa fila inexistente.
        return registration.IsQueue
            ? PublishAsync(string.Empty, message.Destination, mandatory: true, properties, message.Body, cancellationToken)
            : PublishAsync(message.Destination, message.Key ?? registration.RoutingKey ?? string.Empty, mandatory: false, properties, message.Body, cancellationToken);
    }

    internal async Task PublishAsync(
        string exchange, string routingKey, bool mandatory, BasicProperties properties, ReadOnlyMemory<byte> body, CancellationToken cancellationToken)
    {
        var channel = await RentAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            // Com confirmation tracking, o await só termina após o ack do broker (ou lança em nack/return).
            await channel.BasicPublishAsync(exchange, routingKey, mandatory, properties, body, cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            await ReturnAsync(channel).ConfigureAwait(false);
        }
    }

    private async Task<IChannel> RentAsync(CancellationToken cancellationToken)
    {
        await _slots.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            while (_pool.TryTake(out var pooled))
            {
                if (pooled.IsOpen)
                {
                    return pooled;
                }

                await pooled.DisposeAsync().ConfigureAwait(false);
            }

            var connection = await _connections.GetConnectionAsync(cancellationToken).ConfigureAwait(false);
            return await connection
                .CreateChannelAsync(new CreateChannelOptions(publisherConfirmationsEnabled: true, publisherConfirmationTrackingEnabled: true), cancellationToken)
                .ConfigureAwait(false);
        }
        catch
        {
            _slots.Release();
            throw;
        }
    }

    private async ValueTask ReturnAsync(IChannel channel)
    {
        try
        {
            if (channel.IsOpen)
            {
                _pool.Add(channel);
            }
            else
            {
                await channel.DisposeAsync().ConfigureAwait(false);
            }
        }
        finally
        {
            _slots.Release();
        }
    }

    public async ValueTask DisposeAsync()
    {
        while (_pool.TryTake(out var channel))
        {
            await channel.DisposeAsync().ConfigureAwait(false);
        }

        _slots.Dispose();
    }

    public void Dispose()
    {
        while (_pool.TryTake(out var channel))
        {
            channel.Dispose();
        }

        _slots.Dispose();
    }
}
