using System.Collections.Concurrent;
using System.Net.Sockets;
using BuildingBlocks.Messaging.DependencyInjection;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace BuildingBlocks.Messaging.IntegrationTests;

public sealed record IntegrationEvent(string TestId, string Payload);

/// <summary>Guarda as mensagens recebidas por teste (chave = TestId).</summary>
internal static class Inbox
{
    private static readonly ConcurrentDictionary<string, TaskCompletionSource<MessageContext<IntegrationEvent>>> Waiters = new();

    public static Task<MessageContext<IntegrationEvent>> WaitAsync(string testId) =>
        Waiters.GetOrAdd(testId, _ => new(TaskCreationOptions.RunContinuationsAsynchronously)).Task.WaitAsync(TimeSpan.FromSeconds(60));

    public static void Deliver(MessageContext<IntegrationEvent> context) =>
        Waiters.GetOrAdd(context.Message.TestId, _ => new(TaskCreationOptions.RunContinuationsAsynchronously)).TrySetResult(context);
}

internal sealed class CollectingHandler : IMessageHandler<IntegrationEvent>
{
    public Task HandleAsync(MessageContext<IntegrationEvent> context, CancellationToken cancellationToken)
    {
        Inbox.Deliver(context);
        return Task.CompletedTask;
    }
}

internal sealed class FailingHandler : IMessageHandler<IntegrationEvent>
{
    public Task HandleAsync(MessageContext<IntegrationEvent> context, CancellationToken cancellationToken) =>
        throw new InvalidOperationException($"falha proposital {context.Message.TestId}");
}

internal static class TestApp
{
    public static async Task<IHost> StartAsync(Dictionary<string, string?> configuration, Action<IMessagingBuilder> configure)
    {
        var builder = Host.CreateApplicationBuilder();
        builder.Configuration.AddInMemoryCollection(configuration);
        builder.Logging.SetMinimumLevel(LogLevel.Warning);
        builder.Services.AddMessaging(builder.Configuration.GetSection("Messaging"), configure);

        var host = builder.Build();
        await host.StartAsync(TestContext.Current.CancellationToken);
        return host;
    }
}

/// <summary>Pula os testes quando o Docker não responde em poucos segundos.</summary>
internal static class Docker
{
    private static readonly Lazy<bool> Available = new(Probe);

    public static bool IsAvailable => Available.Value;

    public static void EnsureAvailable() =>
        Assert.SkipUnless(Available.Value, "Docker indisponível: inicie o Docker para rodar os testes de integração.");

    private static bool Probe()
    {
        var home = Environment.GetFolderPath(Environment.SpecialFolder.UserProfile);
        var candidates = new[]
        {
            Environment.GetEnvironmentVariable("DOCKER_HOST")?.Replace("unix://", string.Empty, StringComparison.Ordinal),
            Path.Combine(home, ".docker", "desktop", "docker.sock"),
            Path.Combine(home, ".docker", "run", "docker.sock"),
            "/var/run/docker.sock",
        };

        return candidates.Where(c => !string.IsNullOrEmpty(c) && File.Exists(c)).Any(socket => Ping(socket!));
    }

    private static bool Ping(string socketPath)
    {
        try
        {
            using var handler = new SocketsHttpHandler
            {
                ConnectCallback = async (_, ct) =>
                {
                    var socket = new Socket(AddressFamily.Unix, SocketType.Stream, ProtocolType.Unspecified);
                    await socket.ConnectAsync(new UnixDomainSocketEndPoint(socketPath), ct);
                    return new NetworkStream(socket, ownsSocket: true);
                },
            };
            using var client = new HttpClient(handler) { Timeout = TimeSpan.FromSeconds(5) };
            return client.GetStringAsync(new Uri("http://localhost/_ping")).GetAwaiter().GetResult() == "OK";
        }
        catch (Exception ex) when (ex is HttpRequestException or SocketException or TaskCanceledException or IOException or UnauthorizedAccessException)
        {
            return false;
        }
    }
}
