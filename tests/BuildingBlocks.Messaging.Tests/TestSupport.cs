using System.Collections.Concurrent;
using BuildingBlocks.Messaging.Transport;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;

namespace BuildingBlocks.Messaging.Tests;

public sealed record OrderCreated(Guid OrderId, decimal Total, string Status);

internal sealed class FakeTransport : IMessageTransport
{
    public ConcurrentQueue<OutgoingMessage> Sent { get; } = new();

    public string Name => "fake";

    public Task SendAsync(OutgoingMessage message, CancellationToken cancellationToken)
    {
        Sent.Enqueue(message);
        return Task.CompletedTask;
    }
}

internal sealed class FakeProducerRegistration(Type messageType, string destination)
    : ProducerRegistration(messageType, typeof(FakeTransport), destination);

/// <summary>Handler controlável: falha nas primeiras N tentativas.</summary>
internal sealed class RecordingHandler : IMessageHandler<OrderCreated>
{
    public static int FailuresBeforeSuccess { get; set; }

    public static Func<Exception> ExceptionFactory { get; set; } = () => new InvalidOperationException("falha simulada");

    public static ConcurrentQueue<MessageContext<OrderCreated>> Received { get; } = new();

    public static void Reset(int failuresBeforeSuccess = 0, Func<Exception>? exceptionFactory = null)
    {
        FailuresBeforeSuccess = failuresBeforeSuccess;
        ExceptionFactory = exceptionFactory ?? (() => new InvalidOperationException("falha simulada"));
        Received.Clear();
    }

    public Task HandleAsync(MessageContext<OrderCreated> context, CancellationToken cancellationToken)
    {
        Received.Enqueue(context);
        if (context.Attempt <= FailuresBeforeSuccess)
        {
            throw ExceptionFactory();
        }

        return Task.CompletedTask;
    }
}

internal static class TestHost
{
    public static IConfiguration Configuration(Dictionary<string, string?>? values = null) =>
        new ConfigurationBuilder()
            .AddInMemoryCollection(new Dictionary<string, string?> { ["Messaging:ServiceName"] = "orders-api" }
                .Concat(values ?? []).ToDictionary(kv => kv.Key, kv => kv.Value))
            .Build()
            .GetSection("Messaging");

    public static ServiceProvider Build(Action<BuildingBlocks.Messaging.DependencyInjection.IMessagingBuilder> configure, Dictionary<string, string?>? values = null)
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton<FakeTransport>();
        services.AddMessaging(Configuration(values), configure);
        return services.BuildServiceProvider();
    }
}
