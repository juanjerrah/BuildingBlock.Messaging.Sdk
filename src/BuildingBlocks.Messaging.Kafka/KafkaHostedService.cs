using BuildingBlocks.Messaging.Consuming;
using BuildingBlocks.Messaging.Transport;
using Confluent.Kafka;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace BuildingBlocks.Messaging.Kafka;

/// <summary>Cria os tópicos na inicialização e executa um loop de consumo por consumer (× concorrência).</summary>
internal sealed partial class KafkaHostedService(
    KafkaClientConfigFactory configFactory,
    KafkaTransport transport,
    KafkaTopicManager topicManager,
    MessageDispatcher dispatcher,
    IOptions<KafkaSettings> settings,
    IEnumerable<KafkaConsumerDefinition> consumers,
    TimeProvider timeProvider,
    ILogger<KafkaHostedService> logger) : BackgroundService
{
    private static readonly TimeSpan DeadLetterRetryDelay = TimeSpan.FromSeconds(5);

    public override async Task StartAsync(CancellationToken cancellationToken)
    {
        if (settings.Value.AutoCreateTopics)
        {
            await topicManager.EnsureTopicsAsync(cancellationToken).ConfigureAwait(false);
        }

        await base.StartAsync(cancellationToken).ConfigureAwait(false);
    }

    protected override Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var loops = consumers.SelectMany(definition =>
        {
            var concurrency = Math.Max(1, definition.Pipeline.Concurrency ?? settings.Value.Consumer.Concurrency);
            return Enumerable.Range(0, concurrency)
                .Select(_ => Task.Run(() => ConsumeLoopAsync(definition, stoppingToken), CancellationToken.None));
        });

        return Task.WhenAll(loops);
    }

    private async Task ConsumeLoopAsync(KafkaConsumerDefinition definition, CancellationToken stoppingToken)
    {
        var config = configFactory.CreateConsumerConfig(definition);
        using var consumer = new ConsumerBuilder<string?, byte[]>(config)
            .SetErrorHandler((_, error) => LogClientError(logger, definition.Topic, error.Code, error.Reason))
            .Build();

        consumer.Subscribe(definition.Topic);
        LogConsumerStarted(logger, definition.Topic, config.GroupId, definition.Pipeline.HandlerType.Name);

        try
        {
            while (!stoppingToken.IsCancellationRequested)
            {
                ConsumeResult<string?, byte[]>? result;
                try
                {
                    result = consumer.Consume(stoppingToken);
                }
                catch (OperationCanceledException)
                {
                    break;
                }
                catch (ConsumeException ex) when (!ex.Error.IsFatal)
                {
                    LogClientError(logger, definition.Topic, ex.Error.Code, ex.Error.Reason);
                    continue;
                }

                if (result?.Message is null)
                {
                    continue;
                }

                if (!await ProcessAsync(consumer, definition, result, stoppingToken).ConfigureAwait(false))
                {
                    break;
                }
            }
        }
        finally
        {
            // Close faz o commit final dos offsets marcados e sai do grupo sem esperar o session timeout.
            consumer.Close();
        }
    }

    /// <summary>Processa e marca o offset. Retorna <c>false</c> quando o serviço está parando.</summary>
    private async Task<bool> ProcessAsync(
        IConsumer<string?, byte[]> consumer, KafkaConsumerDefinition definition, ConsumeResult<string?, byte[]> result, CancellationToken stoppingToken)
    {
        var headers = KafkaHeaders.Read(result.Message.Headers);
        var incoming = new IncomingMessage
        {
            Body = result.Message.Value ?? [],
            Headers = headers,
            Key = result.Message.Key,
            Source = definition.Topic,
            Transport = KafkaTransport.TransportName,
            Timestamp = result.Message.Timestamp.Type == TimestampType.NotAvailable ? null : result.Message.Timestamp.UtcDateTime,
        };

        ProcessResult outcome;
        try
        {
            outcome = await definition.Pipeline.ProcessAsync(dispatcher, incoming, stoppingToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
            // Offset não marcado: a mensagem será reprocessada após o restart.
            return false;
        }

        if (!outcome.Succeeded)
        {
            if (definition.Pipeline.DeadLetterEnabled)
            {
                try
                {
                    await transport.ProduceAsync(
                            definition.DeadLetterTopic, result.Message.Key, result.Message.Value ?? [],
                            DeadLetterHeaders.Create(incoming, outcome, timeProvider), CancellationToken.None)
                        .ConfigureAwait(false);
                }
                catch (Exception ex)
                {
                    // Sem DLT confirmado não avançamos o offset: volta para a mesma mensagem.
                    LogDeadLetterFailed(logger, ex, definition.Topic, result.Partition.Value, result.Offset.Value);
                    consumer.Seek(result.TopicPartitionOffset);
                    await Task.Delay(DeadLetterRetryDelay, timeProvider, stoppingToken).ConfigureAwait(false);
                    return true;
                }
            }
            else
            {
                LogDiscarded(logger, definition.Topic, result.Partition.Value, result.Offset.Value);
            }
        }

        consumer.StoreOffset(result);
        return true;
    }

    [LoggerMessage(EventId = 4201, Level = LogLevel.Information, Message = "Consumer {Handler} iniciado no tópico {Topic} (grupo {GroupId})")]
    private static partial void LogConsumerStarted(ILogger logger, string topic, string groupId, string handler);

    [LoggerMessage(EventId = 4202, Level = LogLevel.Warning, Message = "Kafka consumer ({Topic}): {Code} {Reason}")]
    private static partial void LogClientError(ILogger logger, string topic, ErrorCode code, string reason);

    [LoggerMessage(EventId = 4203, Level = LogLevel.Error,
        Message = "Falha ao enviar para o dead-letter topic a mensagem de {Topic} [partição {Partition}, offset {Offset}]; tentando novamente")]
    private static partial void LogDeadLetterFailed(ILogger logger, Exception exception, string topic, int partition, long offset);

    [LoggerMessage(EventId = 4204, Level = LogLevel.Warning,
        Message = "Mensagem de {Topic} [partição {Partition}, offset {Offset}] descartada após falha (dead-letter desligada)")]
    private static partial void LogDiscarded(ILogger logger, string topic, int partition, long offset);
}
