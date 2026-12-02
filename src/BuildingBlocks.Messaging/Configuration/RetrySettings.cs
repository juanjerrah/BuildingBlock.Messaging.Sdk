namespace BuildingBlocks.Messaging.Configuration;

/// <summary>Política de retry em memória aplicada quando o handler lança exceção.</summary>
public sealed class RetrySettings
{
    /// <summary>Novas tentativas após a primeira falha. <c>0</c> desliga o retry. Padrão: 3.</summary>
    public int MaxRetries { get; set; } = 3;

    /// <summary>Atraso antes da primeira nova tentativa. Padrão: 1s.</summary>
    public TimeSpan Delay { get; set; } = TimeSpan.FromSeconds(1);

    /// <summary>Dobra o atraso a cada tentativa (1s, 2s, 4s...). Padrão: <c>true</c>.</summary>
    public bool ExponentialBackoff { get; set; } = true;

    /// <summary>Atraso máximo entre tentativas. Padrão: 30s.</summary>
    public TimeSpan MaxDelay { get; set; } = TimeSpan.FromSeconds(30);

    /// <summary>Calcula o atraso antes da tentativa de número <paramref name="retry"/> (começa em 1).</summary>
    public TimeSpan GetDelay(int retry)
    {
        if (!ExponentialBackoff || retry <= 1)
        {
            return Delay <= MaxDelay ? Delay : MaxDelay;
        }

        var factor = Math.Pow(2, retry - 1);
        var delay = TimeSpan.FromMilliseconds(Math.Min(Delay.TotalMilliseconds * factor, MaxDelay.TotalMilliseconds));
        return delay;
    }

    internal RetrySettings Clone() => new()
    {
        MaxRetries = MaxRetries,
        Delay = Delay,
        ExponentialBackoff = ExponentialBackoff,
        MaxDelay = MaxDelay,
    };
}
