using BuildingBlocks.Messaging.Serialization;
using BuildingBlocks.Messaging.Transport;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;

namespace BuildingBlocks.Messaging.Builders;

/// <summary>Opções comuns a todos os producers (chave e serializer).</summary>
public abstract class ProducerBuilderBase<TSelf, TMessage>
    where TSelf : ProducerBuilderBase<TSelf, TMessage>
    where TMessage : class
{
    /// <summary>Cria o builder.</summary>
    protected ProducerBuilderBase(IServiceCollection services, ProducerRegistration registration)
    {
        Services = services;
        Registration = registration;
    }

    /// <summary>Container de DI.</summary>
    protected IServiceCollection Services { get; }

    /// <summary>Registro sendo configurado.</summary>
    protected ProducerRegistration Registration { get; }

    /// <summary>
    /// Define a chave de cada mensagem: partição no Kafka (mensagens com a mesma chave mantêm a ordem)
    /// ou routing key no RabbitMQ.
    /// </summary>
    public TSelf WithKey(Func<TMessage, string?> keySelector)
    {
        ArgumentNullException.ThrowIfNull(keySelector);
        Registration.KeySelector = message => keySelector((TMessage)message);
        return (TSelf)this;
    }

    /// <summary>Usa uma instância de serializer para este tipo.</summary>
    public TSelf UseSerializer(IMessageSerializer serializer)
    {
        ArgumentNullException.ThrowIfNull(serializer);
        Registration.SerializerFactory = _ => serializer;
        return (TSelf)this;
    }

    /// <summary>Usa um serializer resolvido do DI (registrado como singleton se ainda não estiver).</summary>
    public TSelf UseSerializer<TSerializer>()
        where TSerializer : class, IMessageSerializer
    {
        Services.TryAddSingleton<TSerializer>();
        Registration.SerializerFactory = sp => sp.GetRequiredService<TSerializer>();
        return (TSelf)this;
    }
}
