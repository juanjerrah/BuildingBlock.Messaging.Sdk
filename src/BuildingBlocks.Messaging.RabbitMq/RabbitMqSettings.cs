namespace BuildingBlocks.Messaging.RabbitMq;

/// <summary>Configurações do RabbitMQ (seção <c>Messaging:RabbitMq</c>).</summary>
public sealed class RabbitMqSettings
{
    /// <summary>
    /// URI de conexão (<c>amqp://user:pass@host:5672/vhost</c> ou <c>amqps://</c> para TLS).
    /// Quando informada, substitui Host, Port, VirtualHost, Username, Password e UseSsl.
    /// </summary>
    public Uri? ConnectionString { get; set; }

    /// <summary>Host do broker. Padrão: <c>localhost</c>.</summary>
    public string Host { get; set; } = "localhost";

    /// <summary>Porta. Padrão: 5672 (use 5671 com TLS).</summary>
    public int Port { get; set; } = 5672;

    /// <summary>Virtual host. Padrão: <c>/</c>.</summary>
    public string VirtualHost { get; set; } = "/";

    /// <summary>Usuário. Padrão: <c>guest</c>.</summary>
    public string Username { get; set; } = "guest";

    /// <summary>Senha. Padrão: <c>guest</c>.</summary>
    public string Password { get; set; } = "guest";

    /// <summary>Usa TLS. Padrão: <c>false</c>.</summary>
    public bool UseSsl { get; set; }

    /// <summary>Nome da conexão exibido no painel do RabbitMQ. Padrão: <c>Messaging:ServiceName</c>.</summary>
    public string? ClientName { get; set; }

    /// <summary>Mensagens entregues ao consumer antes do ack (prefetch). Padrão: 16.</summary>
    public ushort PrefetchCount { get; set; } = 16;

    /// <summary>Mensagens processadas em paralelo por fila, quando o consumer não define. Padrão: 1.</summary>
    public int ConsumerConcurrency { get; set; } = 1;

    /// <summary>Declara exchanges, filas, bindings e DLQs na inicialização. Padrão: <c>true</c>.</summary>
    public bool AutoDeclareTopology { get; set; } = true;

    /// <summary>Tipo das filas declaradas. Padrão: <see cref="RabbitMqQueueType.Quorum"/>.</summary>
    public RabbitMqQueueType QueueType { get; set; } = RabbitMqQueueType.Quorum;

    /// <summary>Tipo padrão das exchanges declaradas (<c>topic</c>, <c>direct</c>, <c>fanout</c>, <c>headers</c>). Padrão: <c>topic</c>.</summary>
    public string ExchangeType { get; set; } = "topic";

    /// <summary>Canais reutilizados para publicação concorrente. Padrão: 8.</summary>
    public int PublisherChannelPoolSize { get; set; } = 8;

    /// <summary>Tentativas de conexão na inicialização antes de falhar. Padrão: 5.</summary>
    public int ConnectRetries { get; set; } = 5;

    /// <summary>Intervalo entre tentativas de conexão. Padrão: 3s.</summary>
    public TimeSpan ConnectRetryDelay { get; set; } = TimeSpan.FromSeconds(3);
}

/// <summary>Tipo de fila do RabbitMQ.</summary>
public enum RabbitMqQueueType
{
    /// <summary>Fila clássica.</summary>
    Classic,

    /// <summary>Fila quorum (replicada, recomendada para produção).</summary>
    Quorum,
}
