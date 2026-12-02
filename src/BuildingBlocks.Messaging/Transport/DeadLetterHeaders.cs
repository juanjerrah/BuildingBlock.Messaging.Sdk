using System.Globalization;

namespace BuildingBlocks.Messaging.Transport;

/// <summary>Monta os headers enviados junto com a mensagem para a dead-letter.</summary>
public static class DeadLetterHeaders
{
    private const int MaxStackTraceLength = 4096;

    /// <summary>Copia os headers originais e acrescenta os dados da falha.</summary>
    public static Dictionary<string, string> Create(IncomingMessage message, ProcessResult result, TimeProvider? timeProvider = null)
    {
        ArgumentNullException.ThrowIfNull(message);
        ArgumentNullException.ThrowIfNull(result);

        var headers = new Dictionary<string, string>(message.Headers, StringComparer.OrdinalIgnoreCase);
        var exception = result.Exception;
        var stackTrace = exception?.ToString() ?? string.Empty;

        headers[MessageHeaders.FailureReason] = result.Reason == FailureReason.Deserialization ? "deserialization" : "handler";
        headers[MessageHeaders.ExceptionType] = exception?.GetType().FullName ?? "unknown";
        headers[MessageHeaders.ExceptionMessage] = exception?.Message ?? string.Empty;
        headers[MessageHeaders.ExceptionStackTrace] = stackTrace.Length > MaxStackTraceLength ? stackTrace[..MaxStackTraceLength] : stackTrace;
        headers[MessageHeaders.OriginalSource] = message.Source;
        headers[MessageHeaders.Attempts] = result.Attempts.ToString(CultureInfo.InvariantCulture);
        headers[MessageHeaders.FailedAt] = (timeProvider ?? TimeProvider.System).GetUtcNow().ToString("O", CultureInfo.InvariantCulture);

        return headers;
    }
}
