using BuildingBlocks.Messaging.Transport;
using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace BuildingBlocks.Messaging.Kafka;

/// <summary>Cria os tópicos usados pela aplicação (inclusive os de dead-letter) se ainda não existirem.</summary>
internal sealed partial class KafkaTopicManager(
    KafkaClientConfigFactory configFactory,
    IOptions<KafkaSettings> settings,
    IEnumerable<ProducerRegistration> producers,
    IEnumerable<KafkaConsumerDefinition> consumers,
    IEnumerable<KafkaTopicDefinition> topics,
    ILogger<KafkaTopicManager> logger)
{
    public IReadOnlyList<TopicSpecification> BuildSpecifications()
    {
        var defaults = settings.Value.TopicDefaults;
        var definitions = new Dictionary<string, KafkaTopicDefinition>(StringComparer.Ordinal);

        foreach (var topic in topics)
        {
            definitions[topic.Name] = topic;
        }

        var used = producers.OfType<KafkaProducerRegistration>().Select(p => p.Destination)
            .Concat(consumers.Select(c => c.Topic))
            .Concat(consumers.Where(c => c.Pipeline.DeadLetterEnabled).Select(c => c.DeadLetterTopic));

        foreach (var name in used)
        {
            definitions.TryAdd(name, new KafkaTopicDefinition(name));
        }

        return definitions.Values
            .Select(d => new TopicSpecification
            {
                Name = d.Name,
                NumPartitions = d.Partitions ?? defaults.Partitions,
                ReplicationFactor = d.ReplicationFactor ?? defaults.ReplicationFactor,
                Configs = new Dictionary<string, string>(d.Configs),
            })
            .ToList();
    }

    public async Task EnsureTopicsAsync(CancellationToken cancellationToken)
    {
        var specifications = BuildSpecifications();
        if (specifications.Count == 0)
        {
            return;
        }

        using var admin = new AdminClientBuilder(configFactory.CreateAdminConfig()).Build();
        try
        {
            await admin.CreateTopicsAsync(specifications, new CreateTopicsOptions { RequestTimeout = TimeSpan.FromSeconds(30) })
                .WaitAsync(cancellationToken)
                .ConfigureAwait(false);
            var names = string.Join(", ", specifications.Select(s => s.Name));
            LogTopicsCreated(logger, names);
        }
        catch (CreateTopicsException ex)
        {
            var failures = ex.Results.Where(r => r.Error.Code is not (ErrorCode.NoError or ErrorCode.TopicAlreadyExists)).ToList();
            if (failures.Count > 0)
            {
                throw new InvalidOperationException(
                    "Falha ao criar tópicos Kafka: " + string.Join("; ", failures.Select(f => $"{f.Topic}: {f.Error.Reason}")), ex);
            }

            var created = string.Join(", ", ex.Results.Where(r => r.Error.Code == ErrorCode.NoError).Select(r => r.Topic));
            if (created.Length > 0)
            {
                LogTopicsCreated(logger, created);
            }
        }
    }

    [LoggerMessage(EventId = 4101, Level = LogLevel.Information, Message = "Tópicos Kafka criados: {Topics}")]
    private static partial void LogTopicsCreated(ILogger logger, string topics);
}
