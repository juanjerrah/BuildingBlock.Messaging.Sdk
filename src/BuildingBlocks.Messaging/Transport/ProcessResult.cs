namespace BuildingBlocks.Messaging.Transport;

/// <summary>Motivo de falha no processamento.</summary>
public enum FailureReason
{
    /// <summary>O handler lançou exceção em todas as tentativas.</summary>
    Handler,

    /// <summary>O corpo não pôde ser desserializado (não há retry).</summary>
    Deserialization,
}

/// <summary>Resultado do processamento de uma mensagem, usado pelo transporte para ack/dead-letter.</summary>
public sealed class ProcessResult
{
    private ProcessResult(bool succeeded, Exception? exception, FailureReason? reason, int attempts)
    {
        Succeeded = succeeded;
        Exception = exception;
        Reason = reason;
        Attempts = attempts;
    }

    /// <summary>Processado com sucesso.</summary>
    public static ProcessResult Success { get; } = new(true, null, null, 1);

    /// <summary>Indica sucesso.</summary>
    public bool Succeeded { get; }

    /// <summary>Exceção da última tentativa.</summary>
    public Exception? Exception { get; }

    /// <summary>Motivo da falha.</summary>
    public FailureReason? Reason { get; }

    /// <summary>Tentativas feitas.</summary>
    public int Attempts { get; }

    /// <summary>Cria um resultado de falha.</summary>
    public static ProcessResult Failed(Exception exception, FailureReason reason, int attempts) =>
        new(false, exception, reason, attempts);
}
