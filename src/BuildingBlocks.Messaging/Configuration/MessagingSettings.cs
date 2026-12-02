namespace BuildingBlocks.Messaging.Configuration;

/// <summary>Configurações gerais (seção <c>Messaging</c>), compartilhadas pelos transportes.</summary>
public sealed class MessagingSettings
{
    /// <summary>
    /// Nome do serviço. Vai no header <c>producer</c> e é o consumer group padrão do Kafka.
    /// Padrão: nome do assembly de entrada.
    /// </summary>
    public string? ServiceName { get; set; }

    /// <summary>Política de retry padrão dos consumers.</summary>
    public RetrySettings Retry { get; set; } = new();
}
