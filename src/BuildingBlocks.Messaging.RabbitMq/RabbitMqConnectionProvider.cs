using BuildingBlocks.Messaging.Configuration;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using RabbitMQ.Client;
using RabbitMQ.Client.Exceptions;

namespace BuildingBlocks.Messaging.RabbitMq;

/// <summary>Conexão única e compartilhada com o broker, com recuperação automática.</summary>
internal sealed partial class RabbitMqConnectionProvider(
    IOptions<RabbitMqSettings> settings,
    IOptions<MessagingSettings> messagingSettings,
    TimeProvider timeProvider,
    ILogger<RabbitMqConnectionProvider> logger) : IAsyncDisposable, IDisposable
{
    private readonly SemaphoreSlim _lock = new(1, 1);
    private IConnection? _connection;

    public async Task<IConnection> GetConnectionAsync(CancellationToken cancellationToken)
    {
        // Com AutomaticRecoveryEnabled a mesma conexão se reconecta sozinha; nunca criamos uma segunda.
        if (_connection is not null)
        {
            return _connection;
        }

        await _lock.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            return _connection ??= await ConnectAsync(cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            _lock.Release();
        }
    }

    internal ConnectionFactory CreateFactory()
    {
        var s = settings.Value;
        var factory = new ConnectionFactory
        {
            AutomaticRecoveryEnabled = true,
            TopologyRecoveryEnabled = true,
            ClientProvidedName = s.ClientName ?? messagingSettings.Value.ServiceName,
        };

        if (s.ConnectionString is not null)
        {
            factory.Uri = s.ConnectionString;
        }
        else
        {
            factory.HostName = s.Host;
            factory.Port = s.Port;
            factory.VirtualHost = s.VirtualHost;
            factory.UserName = s.Username;
            factory.Password = s.Password;
            factory.Ssl = new SslOption { Enabled = s.UseSsl, ServerName = s.Host };
        }

        return factory;
    }

    private async Task<IConnection> ConnectAsync(CancellationToken cancellationToken)
    {
        var s = settings.Value;
        var factory = CreateFactory();

        for (var attempt = 1; ; attempt++)
        {
            try
            {
                var connection = await factory.CreateConnectionAsync(cancellationToken).ConfigureAwait(false);
                LogConnected(logger, factory.HostName, factory.VirtualHost);
                return connection;
            }
            catch (BrokerUnreachableException ex) when (attempt <= s.ConnectRetries)
            {
                LogConnectRetry(logger, ex, factory.HostName, attempt, s.ConnectRetries);
                await Task.Delay(s.ConnectRetryDelay, timeProvider, cancellationToken).ConfigureAwait(false);
            }
        }
    }

    public async ValueTask DisposeAsync()
    {
        if (_connection is not null)
        {
            await _connection.CloseAsync().ConfigureAwait(false);
            await _connection.DisposeAsync().ConfigureAwait(false);
        }

        _lock.Dispose();
    }

    public void Dispose()
    {
        _connection?.Dispose();
        _lock.Dispose();
    }

    [LoggerMessage(EventId = 3001, Level = LogLevel.Information, Message = "RabbitMQ conectado em {Host} (vhost {VirtualHost})")]
    private static partial void LogConnected(ILogger logger, string host, string virtualHost);

    [LoggerMessage(EventId = 3002, Level = LogLevel.Warning, Message = "RabbitMQ indisponível em {Host} (tentativa {Attempt}/{MaxRetries}); tentando novamente")]
    private static partial void LogConnectRetry(ILogger logger, Exception exception, string host, int attempt, int maxRetries);
}
