using BuildingBlocks.Messaging.Consuming;
using BuildingBlocks.Messaging.Transport;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

namespace BuildingBlocks.Messaging.RabbitMq;

/// <summary>Na inicialização: conecta, declara a topologia e inicia os consumers. No shutdown: fecha os canais.</summary>
internal sealed partial class RabbitMqHostedService(
    RabbitMqConnectionProvider connections,
    RabbitMqTransport transport,
    MessageDispatcher dispatcher,
    IOptions<RabbitMqSettings> settings,
    IEnumerable<ProducerRegistration> producers,
    IEnumerable<RabbitMqConsumerDefinition> consumers,
    IEnumerable<RabbitMqExchangeDefinition> exchanges,
    TimeProvider timeProvider,
    ILogger<RabbitMqHostedService> logger) : IHostedService, IDisposable
{
    private readonly CancellationTokenSource _stopping = new();
    private readonly List<IChannel> _channels = [];

    public async Task StartAsync(CancellationToken cancellationToken)
    {
        var connection = await connections.GetConnectionAsync(cancellationToken).ConfigureAwait(false);

        if (settings.Value.AutoDeclareTopology)
        {
            var topology = RabbitMqTopology.Build(settings.Value, producers.OfType<RabbitMqProducerRegistration>(), consumers, exchanges);
            var channel = await connection.CreateChannelAsync(cancellationToken: cancellationToken).ConfigureAwait(false);
            await using (channel.ConfigureAwait(false))
            {
                await topology.ApplyAsync(channel, cancellationToken).ConfigureAwait(false);
            }
        }

        foreach (var consumer in consumers)
        {
            await StartConsumerAsync(connection, consumer, cancellationToken).ConfigureAwait(false);
        }
    }

    public async Task StopAsync(CancellationToken cancellationToken)
    {
        await _stopping.CancelAsync().ConfigureAwait(false);

        foreach (var channel in _channels)
        {
            try
            {
                // Sem o token do host de propósito: o RabbitMQ.Client guarda o token do CloseAsync no
                // motivo do fechamento e, com ele, o fechamento posterior da conexão trava até o timeout
                // quando o host é descartado de forma síncrona (Host.Dispose). O próprio cliente limita
                // o fechamento do canal pelo ContinuationTimeout.
                await channel.CloseAsync(CancellationToken.None).ConfigureAwait(false);
                await channel.DisposeAsync().ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                LogUnexpected(logger, ex, "fechar canal");
            }
        }

        _channels.Clear();
    }

    public void Dispose() => _stopping.Dispose();

    private async Task StartConsumerAsync(IConnection connection, RabbitMqConsumerDefinition definition, CancellationToken cancellationToken)
    {
        var s = settings.Value;
        var concurrency = (ushort)Math.Clamp(definition.Pipeline.Concurrency ?? s.ConsumerConcurrency, 1, ushort.MaxValue);
        var prefetch = definition.Prefetch ?? Math.Max(s.PrefetchCount, concurrency);

        var channel = await connection
            .CreateChannelAsync(new CreateChannelOptions(false, false, consumerDispatchConcurrency: concurrency), cancellationToken)
            .ConfigureAwait(false);
        _channels.Add(channel);

        await channel.BasicQosAsync(0, prefetch, false, cancellationToken).ConfigureAwait(false);

        var consumer = new AsyncEventingBasicConsumer(channel);
        consumer.ReceivedAsync += (_, delivery) => HandleDeliveryAsync(channel, definition, delivery);

        await channel.BasicConsumeAsync(definition.Queue, autoAck: false, consumer, cancellationToken).ConfigureAwait(false);
        LogConsumerStarted(logger, definition.Queue, definition.Pipeline.HandlerType.Name, concurrency, prefetch);
    }

    private async Task HandleDeliveryAsync(IChannel channel, RabbitMqConsumerDefinition definition, BasicDeliverEventArgs delivery)
    {
        var headers = RabbitMqHeaders.Read(delivery.BasicProperties);
        var incoming = new IncomingMessage
        {
            Body = delivery.Body,
            Headers = headers,
            Key = delivery.RoutingKey,
            Source = definition.Queue,
            Transport = RabbitMqTransport.TransportName,
            Timestamp = RabbitMqHeaders.ReadTimestamp(delivery.BasicProperties, headers),
        };

        try
        {
            var result = await definition.Pipeline.ProcessAsync(dispatcher, incoming, _stopping.Token).ConfigureAwait(false);

            if (result.Succeeded)
            {
                await channel.BasicAckAsync(delivery.DeliveryTag, false).ConfigureAwait(false);
                return;
            }

            if (!definition.Pipeline.DeadLetterEnabled)
            {
                await channel.BasicNackAsync(delivery.DeliveryTag, false, requeue: false).ConfigureAwait(false);
                return;
            }

            try
            {
                var deadLetterHeaders = DeadLetterHeaders.Create(incoming, result, timeProvider);
                await transport.PublishAsync(
                        definition.DeadLetterExchange, string.Empty, mandatory: true,
                        RabbitMqHeaders.CreateProperties(deadLetterHeaders), delivery.Body, CancellationToken.None)
                    .ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                // Sem DLQ confirmada a mensagem volta para a fila: nada é perdido.
                LogDeadLetterFailed(logger, ex, definition.Queue);
                await channel.BasicNackAsync(delivery.DeliveryTag, false, requeue: true).ConfigureAwait(false);
                return;
            }

            await channel.BasicAckAsync(delivery.DeliveryTag, false).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (_stopping.IsCancellationRequested)
        {
            await TryNackAsync(channel, delivery.DeliveryTag).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            LogUnexpected(logger, ex, $"processar mensagem da fila {definition.Queue}");
            await TryNackAsync(channel, delivery.DeliveryTag).ConfigureAwait(false);
        }
    }

    private async Task TryNackAsync(IChannel channel, ulong deliveryTag)
    {
        try
        {
            if (channel.IsOpen)
            {
                await channel.BasicNackAsync(deliveryTag, false, requeue: true).ConfigureAwait(false);
            }
        }
        catch (Exception ex)
        {
            // Canal fechado: o broker devolve as mensagens sem ack para a fila automaticamente.
            LogUnexpected(logger, ex, "devolver mensagem para a fila");
        }
    }

    [LoggerMessage(EventId = 3101, Level = LogLevel.Information,
        Message = "Consumer {Handler} iniciado na fila {Queue} (concorrência {Concurrency}, prefetch {Prefetch})")]
    private static partial void LogConsumerStarted(ILogger logger, string queue, string handler, int concurrency, int prefetch);

    [LoggerMessage(EventId = 3102, Level = LogLevel.Error,
        Message = "Falha ao enviar mensagem da fila {Queue} para a dead-letter; ela voltará para a fila")]
    private static partial void LogDeadLetterFailed(ILogger logger, Exception exception, string queue);

    [LoggerMessage(EventId = 3103, Level = LogLevel.Error, Message = "Erro inesperado ao {Operation}")]
    private static partial void LogUnexpected(ILogger logger, Exception exception, string operation);
}
