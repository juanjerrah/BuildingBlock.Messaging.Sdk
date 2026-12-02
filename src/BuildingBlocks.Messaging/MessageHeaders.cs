namespace BuildingBlocks.Messaging;

/// <summary>Nomes dos headers padronizados enviados e lidos pelo building block.</summary>
public static class MessageHeaders
{
    /// <summary>Id único da mensagem.</summary>
    public const string MessageId = "message-id";

    /// <summary>Correlation id do fluxo de negócio.</summary>
    public const string CorrelationId = "correlation-id";

    /// <summary>Nome do contrato (tipo da mensagem).</summary>
    public const string MessageType = "message-type";

    /// <summary>Formato do corpo (ex.: <c>application/json</c>).</summary>
    public const string ContentType = "content-type";

    /// <summary>Data/hora da produção em ISO 8601 (UTC).</summary>
    public const string ProducedAt = "produced-at";

    /// <summary>Nome do serviço que produziu a mensagem.</summary>
    public const string Producer = "producer";

    /// <summary>Contexto de trace W3C (OpenTelemetry).</summary>
    public const string TraceParent = "traceparent";

    /// <summary>Tipo da exceção que levou a mensagem para a dead-letter.</summary>
    public const string ExceptionType = "x-exception-type";

    /// <summary>Mensagem da exceção que levou a mensagem para a dead-letter.</summary>
    public const string ExceptionMessage = "x-exception-message";

    /// <summary>Stack trace (truncado) da exceção.</summary>
    public const string ExceptionStackTrace = "x-exception-stacktrace";

    /// <summary>Motivo da falha: <c>handler</c> ou <c>deserialization</c>.</summary>
    public const string FailureReason = "x-failure-reason";

    /// <summary>Fila ou tópico de onde a mensagem veio.</summary>
    public const string OriginalSource = "x-original-source";

    /// <summary>Quantidade de tentativas feitas antes da dead-letter.</summary>
    public const string Attempts = "x-attempts";

    /// <summary>Data/hora (UTC) em que a mensagem foi para a dead-letter.</summary>
    public const string FailedAt = "x-failed-at";
}
