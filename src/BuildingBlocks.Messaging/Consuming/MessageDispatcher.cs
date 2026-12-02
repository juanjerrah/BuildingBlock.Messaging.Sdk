using BuildingBlocks.Messaging.Configuration;
using BuildingBlocks.Messaging.Diagnostics;
using BuildingBlocks.Messaging.Serialization;
using BuildingBlocks.Messaging.Transport;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace BuildingBlocks.Messaging.Consuming;

/// <summary>
/// Executa o handler de uma mensagem: desserializa, cria o escopo de DI, aplica retry e devolve o
/// <see cref="ProcessResult"/> para o transporte decidir entre ack e dead-letter.
/// </summary>
public sealed partial class MessageDispatcher(
    IServiceProvider services,
    IServiceScopeFactory scopeFactory,
    IOptions<MessagingSettings> settings,
    TimeProvider timeProvider,
    ILogger<MessageDispatcher> logger)
{
    internal async Task<ProcessResult> DispatchAsync<TMessage, THandler>(
        ConsumerPipeline pipeline, IncomingMessage incoming, CancellationToken cancellationToken)
        where TMessage : class
        where THandler : class, IMessageHandler<TMessage>
    {
        using var activity = MessagingTelemetry.StartProcess(incoming);
        var messageId = incoming.Headers.GetValueOrDefault(MessageHeaders.MessageId) ?? "(sem id)";

        TMessage message;
        try
        {
            var serializer = pipeline.ResolveSerializer(services);
            message = await serializer.DeserializeAsync<TMessage>(
                    incoming.Body, new MessageSerializationContext(incoming.Source, incoming.Headers), cancellationToken)
                .ConfigureAwait(false)
                ?? throw new InvalidDataException("A mensagem desserializada é nula.");
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            LogDeserializationFailed(logger, ex, incoming.Source, messageId, typeof(TMessage).Name);
            return ProcessResult.Failed(ex, FailureReason.Deserialization, 0);
        }

        var retry = pipeline.Retry ?? settings.Value.Retry;

        for (var attempt = 1; ; attempt++)
        {
            try
            {
                var context = new MessageContext<TMessage>
                {
                    Message = message,
                    MessageId = messageId,
                    CorrelationId = incoming.Headers.GetValueOrDefault(MessageHeaders.CorrelationId),
                    Key = incoming.Key,
                    Source = incoming.Source,
                    Transport = incoming.Transport,
                    Timestamp = incoming.Timestamp,
                    Attempt = attempt,
                    Headers = incoming.Headers,
                };

                var scope = scopeFactory.CreateAsyncScope();
                await using (scope.ConfigureAwait(false))
                {
                    var handler = scope.ServiceProvider.GetRequiredService<THandler>();
                    await handler.HandleAsync(context, cancellationToken).ConfigureAwait(false);
                }

                return ProcessResult.Success;
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception ex)
            {
                if (attempt > retry.MaxRetries || !pipeline.IsRetryable(ex))
                {
                    LogHandlerFailed(logger, ex, incoming.Source, messageId, attempt);
                    return ProcessResult.Failed(ex, FailureReason.Handler, attempt);
                }

                var delay = retry.GetDelay(attempt);
                LogRetrying(logger, ex, incoming.Source, messageId, attempt, retry.MaxRetries + 1, delay.TotalMilliseconds);
                await Task.Delay(delay, timeProvider, cancellationToken).ConfigureAwait(false);
            }
        }
    }

    [LoggerMessage(EventId = 2001, Level = LogLevel.Error,
        Message = "Mensagem {MessageId} de {Source} não pôde ser desserializada para {MessageType}; será enviada para a dead-letter sem retry")]
    private static partial void LogDeserializationFailed(ILogger logger, Exception exception, string source, string messageId, string messageType);

    [LoggerMessage(EventId = 2002, Level = LogLevel.Warning,
        Message = "Falha ao processar a mensagem {MessageId} de {Source} (tentativa {Attempt}/{MaxAttempts}); nova tentativa em {DelayMilliseconds}ms")]
    private static partial void LogRetrying(ILogger logger, Exception exception, string source, string messageId, int attempt, int maxAttempts, double delayMilliseconds);

    [LoggerMessage(EventId = 2003, Level = LogLevel.Error,
        Message = "Mensagem {MessageId} de {Source} falhou após {Attempts} tentativa(s)")]
    private static partial void LogHandlerFailed(ILogger logger, Exception exception, string source, string messageId, int attempts);
}
