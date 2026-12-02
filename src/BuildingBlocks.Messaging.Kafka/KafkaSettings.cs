using Confluent.Kafka;
using Confluent.SchemaRegistry;

namespace BuildingBlocks.Messaging.Kafka;

/// <summary>Configurações do Kafka (seção <c>Messaging:Kafka</c>).</summary>
public sealed class KafkaSettings
{
    /// <summary>Brokers separados por vírgula. Padrão: <c>localhost:9092</c>.</summary>
    public string BootstrapServers { get; set; } = "localhost:9092";

    /// <summary>Client id. Padrão: <c>Messaging:ServiceName</c>.</summary>
    public string? ClientId { get; set; }

    /// <summary>Protocolo de segurança (<c>Plaintext</c>, <c>Ssl</c>, <c>SaslPlaintext</c>, <c>SaslSsl</c>).</summary>
    public SecurityProtocol? SecurityProtocol { get; set; }

    /// <summary>Mecanismo SASL (<c>Plain</c>, <c>ScramSha256</c>, <c>ScramSha512</c>, <c>OAuthBearer</c>...).</summary>
    public SaslMechanism? SaslMechanism { get; set; }

    /// <summary>Usuário SASL.</summary>
    public string? SaslUsername { get; set; }

    /// <summary>Senha SASL.</summary>
    public string? SaslPassword { get; set; }

    /// <summary>Caminho do certificado CA para TLS.</summary>
    public string? SslCaLocation { get; set; }

    /// <summary>Cria os tópicos usados (e os <c>.dlt</c>) na inicialização. Padrão: <c>true</c>.</summary>
    public bool AutoCreateTopics { get; set; } = true;

    /// <summary>Partições e replicação dos tópicos criados automaticamente.</summary>
    public KafkaTopicDefaults TopicDefaults { get; set; } = new();

    /// <summary>Configurações do producer.</summary>
    public KafkaProducerSettings Producer { get; set; } = new();

    /// <summary>Configurações dos consumers.</summary>
    public KafkaConsumerSettings Consumer { get; set; } = new();

    /// <summary>Schema Registry (obrigatório para Avro).</summary>
    public SchemaRegistrySettings SchemaRegistry { get; set; } = new();

    /// <summary>Propriedades extras do librdkafka aplicadas a todos os clients (ex.: <c>"socket.keepalive.enable": "true"</c>).</summary>
    public IDictionary<string, string> Properties { get; } = new Dictionary<string, string>(StringComparer.Ordinal);
}

/// <summary>Padrões dos tópicos criados automaticamente.</summary>
public sealed class KafkaTopicDefaults
{
    /// <summary>Partições. Padrão: <c>-1</c> (padrão do broker, <c>num.partitions</c>).</summary>
    public int Partitions { get; set; } = -1;

    /// <summary>Fator de replicação. Padrão: <c>-1</c> (padrão do broker).</summary>
    public short ReplicationFactor { get; set; } = -1;
}

/// <summary>Configurações do producer.</summary>
public sealed class KafkaProducerSettings
{
    /// <summary>Confirmação exigida (<c>All</c>, <c>Leader</c>, <c>None</c>). Padrão: <c>All</c>.</summary>
    public Acks Acks { get; set; } = Acks.All;

    /// <summary>Producer idempotente (sem duplicatas em retries do client). Padrão: <c>true</c>.</summary>
    public bool EnableIdempotence { get; set; } = true;

    /// <summary>Espera (ms) para agrupar mensagens em lote.</summary>
    public double? LingerMs { get; set; }

    /// <summary>Compressão (<c>None</c>, <c>Gzip</c>, <c>Snappy</c>, <c>Lz4</c>, <c>Zstd</c>).</summary>
    public CompressionType? CompressionType { get; set; }

    /// <summary>Tempo máximo (ms) para entregar uma mensagem, incluindo retries do client.</summary>
    public int? MessageTimeoutMs { get; set; }
}

/// <summary>Configurações dos consumers.</summary>
public sealed class KafkaConsumerSettings
{
    /// <summary>Consumer group padrão. Padrão: <c>Messaging:ServiceName</c>.</summary>
    public string? GroupId { get; set; }

    /// <summary>Onde começar quando o grupo não tem offset salvo. Padrão: <c>Earliest</c>.</summary>
    public AutoOffsetReset AutoOffsetReset { get; set; } = AutoOffsetReset.Earliest;

    /// <summary>Consumers em paralelo por tópico (limitado pelo número de partições). Padrão: 1.</summary>
    public int Concurrency { get; set; } = 1;

    /// <summary>Timeout de sessão (ms).</summary>
    public int? SessionTimeoutMs { get; set; }

    /// <summary>Tempo máximo (ms) entre polls antes do rebalance. Aumente se o handler for lento.</summary>
    public int? MaxPollIntervalMs { get; set; }
}

/// <summary>Configurações do Schema Registry (Avro).</summary>
public sealed class SchemaRegistrySettings
{
    /// <summary>URL do Schema Registry (ex.: <c>http://schema-registry:8081</c>).</summary>
    public string? Url { get; set; }

    /// <summary>Credenciais no formato <c>usuario:senha</c>.</summary>
    public string? BasicAuthUserInfo { get; set; }

    /// <summary>Registra o schema automaticamente ao produzir. Em produção costuma ser <c>false</c>. Padrão: <c>true</c>.</summary>
    public bool AutoRegisterSchemas { get; set; } = true;

    /// <summary>Usa a última versão registrada do schema (exige <c>AutoRegisterSchemas = false</c>).</summary>
    public bool UseLatestVersion { get; set; }

    /// <summary>Estratégia de nome do subject. Padrão: <c>Topic</c> (<c>{topico}-value</c>).</summary>
    public SubjectNameStrategy SubjectNameStrategy { get; set; } = SubjectNameStrategy.Topic;
}
