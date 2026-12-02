using BuildingBlocks.Messaging.Configuration;
using BuildingBlocks.Messaging.Consuming;
using BuildingBlocks.Messaging.Serialization;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;

namespace BuildingBlocks.Messaging.Builders;

/// <summary>Opções comuns a todos os consumers (retry, dead-letter, paralelismo, serializer).</summary>
public abstract class ConsumerBuilderBase<TSelf>
    where TSelf : ConsumerBuilderBase<TSelf>
{
    /// <summary>Cria o builder.</summary>
    protected ConsumerBuilderBase(IServiceCollection services, ConsumerPipeline pipeline)
    {
        Services = services;
        Pipeline = pipeline;
    }

    /// <summary>Container de DI.</summary>
    protected IServiceCollection Services { get; }

    /// <summary>Pipeline sendo configurado.</summary>
    protected ConsumerPipeline Pipeline { get; }

    /// <summary>Define o retry deste consumer (sobrescreve <c>Messaging:Retry</c>).</summary>
    public TSelf Retry(int maxRetries, TimeSpan? delay = null, bool exponentialBackoff = true)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(maxRetries);

        Pipeline.Retry = new RetrySettings
        {
            MaxRetries = maxRetries,
            Delay = delay ?? TimeSpan.FromSeconds(1),
            ExponentialBackoff = exponentialBackoff,
        };
        return (TSelf)this;
    }

    /// <summary>Define o retry deste consumer com todas as opções.</summary>
    public TSelf Retry(Action<RetrySettings> configure)
    {
        ArgumentNullException.ThrowIfNull(configure);

        var retry = new RetrySettings();
        configure(retry);
        Pipeline.Retry = retry;
        return (TSelf)this;
    }

    /// <summary>Desliga o retry: a primeira falha já vai para a dead-letter.</summary>
    public TSelf NoRetry() => Retry(0);

    /// <summary>Exceções deste tipo (ou derivadas) vão direto para a dead-letter, sem retry.</summary>
    public TSelf DoNotRetryOn<TException>()
        where TException : Exception
    {
        Pipeline.NonRetryableExceptions.Add(typeof(TException));
        return (TSelf)this;
    }

    /// <summary>Liga ou desliga a dead-letter (padrão: ligada). Desligada, a mensagem com falha é descartada.</summary>
    public TSelf DeadLetter(bool enabled = true)
    {
        Pipeline.DeadLetterEnabled = enabled;
        return (TSelf)this;
    }

    /// <summary>Quantidade de mensagens processadas em paralelo por instância do serviço.</summary>
    public TSelf Concurrency(int concurrency)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(concurrency, 1);
        Pipeline.Concurrency = concurrency;
        return (TSelf)this;
    }

    /// <summary>Usa uma instância de serializer para este consumer.</summary>
    public TSelf UseSerializer(IMessageSerializer serializer)
    {
        ArgumentNullException.ThrowIfNull(serializer);
        Pipeline.SerializerFactory = _ => serializer;
        return (TSelf)this;
    }

    /// <summary>Usa um serializer resolvido do DI (registrado como singleton se ainda não estiver).</summary>
    public TSelf UseSerializer<TSerializer>()
        where TSerializer : class, IMessageSerializer
    {
        Services.TryAddSingleton<TSerializer>();
        Pipeline.SerializerFactory = sp => sp.GetRequiredService<TSerializer>();
        return (TSelf)this;
    }
}
