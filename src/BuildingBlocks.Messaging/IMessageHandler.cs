namespace BuildingBlocks.Messaging;

/// <summary>
/// Processa mensagens do tipo <typeparamref name="TMessage"/>. Uma instância é criada por mensagem,
/// dentro de um escopo de DI próprio (pode injetar serviços <c>Scoped</c>, como <c>DbContext</c>).
/// </summary>
/// <remarks>
/// Retorne normalmente para confirmar a mensagem. Lance uma exceção para acionar o retry e,
/// esgotadas as tentativas, o envio para a dead-letter.
/// </remarks>
public interface IMessageHandler<TMessage>
    where TMessage : class
{
    /// <summary>Processa a mensagem.</summary>
    Task HandleAsync(MessageContext<TMessage> context, CancellationToken cancellationToken);
}
