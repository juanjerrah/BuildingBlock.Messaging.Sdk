using System.Text;
using System.Text.Json;
using BuildingBlocks.Messaging.Configuration;
using BuildingBlocks.Messaging.Consuming;
using BuildingBlocks.Messaging.Transport;
using Microsoft.Extensions.DependencyInjection;

namespace BuildingBlocks.Messaging.Tests;

[Collection(nameof(RecordingHandler))]
public sealed class DispatcherTests
{
    private static readonly JsonSerializerOptions Json = new(JsonSerializerDefaults.Web);

    private static IncomingMessage Incoming(string? body = null) => new()
    {
        Body = Encoding.UTF8.GetBytes(body ?? JsonSerializer.Serialize(new OrderCreated(Guid.NewGuid(), 99.9m, "Paid"), Json)),
        Headers = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase)
        {
            [MessageHeaders.MessageId] = "msg-1",
            [MessageHeaders.CorrelationId] = "corr-1",
        },
        Key = "key-1",
        Source = "orders.order-created",
        Transport = "fake",
    };

    private static async Task<ProcessResult> ProcessAsync(ConsumerPipeline pipeline, IncomingMessage message, CancellationToken cancellationToken = default)
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddScoped<RecordingHandler>();
        services.AddMessaging(_ => { });
        await using var provider = services.BuildServiceProvider();
        return await pipeline.ProcessAsync(provider.GetRequiredService<MessageDispatcher>(), message, cancellationToken);
    }

    private static ConsumerPipeline Pipeline(int maxRetries = 3)
    {
        var pipeline = ConsumerPipeline.Create<OrderCreated, RecordingHandler>();
        pipeline.Retry = new RetrySettings { MaxRetries = maxRetries, Delay = TimeSpan.FromMilliseconds(1) };
        return pipeline;
    }

    [Fact]
    public async Task Sucesso_entrega_mensagem_e_metadados_ao_handler()
    {
        RecordingHandler.Reset();

        var result = await ProcessAsync(Pipeline(), Incoming(), TestContext.Current.CancellationToken);

        var context = Assert.Single(RecordingHandler.Received);
        Assert.True(result.Succeeded);
        Assert.Equal((99.9m, "msg-1", "corr-1", "key-1", "orders.order-created", 1),
            (context.Message.Total, context.MessageId, context.CorrelationId, context.Key, context.Source, context.Attempt));
    }

    [Fact]
    public async Task Falha_transitoria_e_repetida_ate_dar_certo()
    {
        RecordingHandler.Reset(failuresBeforeSuccess: 2);

        var result = await ProcessAsync(Pipeline(maxRetries: 3), Incoming(), TestContext.Current.CancellationToken);

        Assert.True(result.Succeeded);
        Assert.Equal([1, 2, 3], RecordingHandler.Received.Select(c => c.Attempt));
    }

    [Fact]
    public async Task Esgotadas_as_tentativas_retorna_falha_para_dead_letter()
    {
        RecordingHandler.Reset(failuresBeforeSuccess: int.MaxValue);

        var result = await ProcessAsync(Pipeline(maxRetries: 2), Incoming(), TestContext.Current.CancellationToken);

        Assert.False(result.Succeeded);
        Assert.Equal((FailureReason.Handler, 3), (result.Reason!.Value, result.Attempts));
        Assert.IsType<InvalidOperationException>(result.Exception);
    }

    [Fact]
    public async Task DoNotRetryOn_vai_direto_para_falha()
    {
        RecordingHandler.Reset(failuresBeforeSuccess: int.MaxValue, () => new ArgumentException("inválido"));
        var pipeline = Pipeline(maxRetries: 5);
        pipeline.NonRetryableExceptions.Add(typeof(ArgumentException));

        var result = await ProcessAsync(pipeline, Incoming(), TestContext.Current.CancellationToken);

        Assert.Equal(1, result.Attempts);
        Assert.Single(RecordingHandler.Received);
    }

    [Fact]
    public async Task Json_invalido_falha_sem_chamar_o_handler()
    {
        RecordingHandler.Reset();

        var result = await ProcessAsync(Pipeline(), Incoming("{ invalido"), TestContext.Current.CancellationToken);

        Assert.Equal(FailureReason.Deserialization, result.Reason);
        Assert.Empty(RecordingHandler.Received);
    }

    [Fact]
    public async Task Cancelamento_durante_o_retry_propaga_excecao()
    {
        RecordingHandler.Reset(failuresBeforeSuccess: int.MaxValue);
        var pipeline = ConsumerPipeline.Create<OrderCreated, RecordingHandler>();
        pipeline.Retry = new RetrySettings { MaxRetries = 5, Delay = TimeSpan.FromSeconds(30) };
        using var cts = new CancellationTokenSource(TimeSpan.FromMilliseconds(100));

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => ProcessAsync(pipeline, Incoming(), cts.Token));
    }

    [Fact]
    public void DeadLetterHeaders_preserva_originais_e_adiciona_dados_da_falha()
    {
        var incoming = Incoming();
        var result = ProcessResult.Failed(new InvalidOperationException("boom"), FailureReason.Handler, 4);

        var headers = DeadLetterHeaders.Create(incoming, result);

        Assert.Equal("msg-1", headers[MessageHeaders.MessageId]);
        Assert.Equal("System.InvalidOperationException", headers[MessageHeaders.ExceptionType]);
        Assert.Equal("boom", headers[MessageHeaders.ExceptionMessage]);
        Assert.Equal("handler", headers[MessageHeaders.FailureReason]);
        Assert.Equal("orders.order-created", headers[MessageHeaders.OriginalSource]);
        Assert.Equal("4", headers[MessageHeaders.Attempts]);
    }

    [Theory]
    [InlineData(1, 1000)]
    [InlineData(2, 2000)]
    [InlineData(3, 4000)]
    [InlineData(10, 30000)]
    public void Backoff_exponencial_respeita_o_maximo(int retry, int expectedMs)
    {
        var settings = new RetrySettings { Delay = TimeSpan.FromSeconds(1), MaxDelay = TimeSpan.FromSeconds(30) };
        Assert.Equal(TimeSpan.FromMilliseconds(expectedMs), settings.GetDelay(retry));
    }
}

[CollectionDefinition(nameof(RecordingHandler), DisableParallelization = true)]
public sealed class RecordingHandlerGroup;
