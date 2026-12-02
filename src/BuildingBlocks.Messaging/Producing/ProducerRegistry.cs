using BuildingBlocks.Messaging.Transport;

namespace BuildingBlocks.Messaging.Producing;

/// <summary>Índice tipo de mensagem → registro do producer.</summary>
internal sealed class ProducerRegistry
{
    private readonly Dictionary<Type, ProducerRegistration> _registrations = [];

    public ProducerRegistry(IEnumerable<ProducerRegistration> registrations)
    {
        foreach (var registration in registrations)
        {
            if (!_registrations.TryAdd(registration.MessageType, registration))
            {
                throw new InvalidOperationException(
                    $"O tipo '{registration.MessageType.Name}' foi registrado como producer mais de uma vez. Cada tipo de mensagem deve ter um único destino.");
            }
        }
    }

    public ProducerRegistration Get(Type messageType) =>
        _registrations.TryGetValue(messageType, out var registration)
            ? registration
            : throw new InvalidOperationException(
                $"Nenhum producer registrado para '{messageType.Name}'. Registre com rabbit.Produce<{messageType.Name}>() ou kafka.Produce<{messageType.Name}>().");
}
