using RabbitMQ.Client;

namespace BuildingBlocks.Messaging.RabbitMq;

internal sealed record ExchangeDeclaration(string Name, string Type);

internal sealed record QueueDeclaration(string Name, Dictionary<string, object?> Arguments);

internal sealed record BindingDeclaration(string Queue, string Exchange, string RoutingKey);

/// <summary>Calcula (de forma pura, testável) e aplica a topologia: exchanges, filas, DLQs e bindings.</summary>
internal sealed class RabbitMqTopology
{
    public List<ExchangeDeclaration> Exchanges { get; } = [];

    public List<QueueDeclaration> Queues { get; } = [];

    public List<BindingDeclaration> Bindings { get; } = [];

    public static RabbitMqTopology Build(
        RabbitMqSettings settings,
        IEnumerable<RabbitMqProducerRegistration> producers,
        IEnumerable<RabbitMqConsumerDefinition> consumers,
        IEnumerable<RabbitMqExchangeDefinition> exchanges)
    {
        var topology = new RabbitMqTopology();

        foreach (var exchange in exchanges)
        {
            topology.AddExchange(exchange.Name, exchange.Type ?? settings.ExchangeType);
        }

        foreach (var producer in producers.Where(p => !p.IsQueue))
        {
            topology.AddExchange(producer.Destination, producer.ExchangeType ?? settings.ExchangeType);
        }

        foreach (var consumer in consumers)
        {
            var arguments = new Dictionary<string, object?>(consumer.QueueArguments)
            {
                ["x-queue-type"] = (consumer.QueueType ?? settings.QueueType) == RabbitMqQueueType.Quorum ? "quorum" : "classic",
            };

            if (consumer.Pipeline.DeadLetterEnabled)
            {
                arguments["x-dead-letter-exchange"] = consumer.DeadLetterExchange;
                topology.AddExchange(consumer.DeadLetterExchange, "fanout");
                topology.Queues.Add(new QueueDeclaration(consumer.DeadLetterQueue, new() { ["x-queue-type"] = arguments["x-queue-type"] }));
                topology.Bindings.Add(new BindingDeclaration(consumer.DeadLetterQueue, consumer.DeadLetterExchange, string.Empty));
            }

            topology.Queues.Add(new QueueDeclaration(consumer.Queue, arguments));

            foreach (var binding in consumer.Bindings)
            {
                topology.AddExchange(binding.Exchange, binding.ExchangeType ?? settings.ExchangeType);
                topology.Bindings.Add(new BindingDeclaration(consumer.Queue, binding.Exchange, binding.RoutingKey));
            }
        }

        return topology;
    }

    public async Task ApplyAsync(IChannel channel, CancellationToken cancellationToken)
    {
        foreach (var exchange in Exchanges)
        {
            await channel.ExchangeDeclareAsync(exchange.Name, exchange.Type, durable: true, autoDelete: false, cancellationToken: cancellationToken)
                .ConfigureAwait(false);
        }

        foreach (var queue in Queues)
        {
            await channel.QueueDeclareAsync(queue.Name, durable: true, exclusive: false, autoDelete: false, arguments: queue.Arguments, cancellationToken: cancellationToken)
                .ConfigureAwait(false);
        }

        foreach (var binding in Bindings)
        {
            await channel.QueueBindAsync(binding.Queue, binding.Exchange, binding.RoutingKey, cancellationToken: cancellationToken)
                .ConfigureAwait(false);
        }
    }

    private void AddExchange(string name, string type)
    {
        var existing = Exchanges.FirstOrDefault(e => e.Name == name);
        if (existing is null)
        {
            Exchanges.Add(new ExchangeDeclaration(name, type));
        }
        else if (!string.Equals(existing.Type, type, StringComparison.OrdinalIgnoreCase))
        {
            throw new InvalidOperationException(
                $"A exchange '{name}' foi configurada com tipos diferentes ('{existing.Type}' e '{type}').");
        }
    }
}
