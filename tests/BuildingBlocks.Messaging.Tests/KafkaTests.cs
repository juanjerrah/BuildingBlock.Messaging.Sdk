using BuildingBlocks.Messaging.Kafka;
using BuildingBlocks.Messaging.Kafka.Avro;
using Confluent.Kafka;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;

namespace BuildingBlocks.Messaging.Tests;

public sealed class KafkaTests
{
    [Fact]
    public void Configuracao_do_appsettings_vira_config_do_librdkafka()
    {
        using var provider = TestHost.Build(m => m.UseKafka(k => k.Consume<OrderCreated, RecordingHandler>("orders")), new()
        {
            ["Messaging:Kafka:BootstrapServers"] = "b1:9092,b2:9092",
            ["Messaging:Kafka:SecurityProtocol"] = "SaslSsl",
            ["Messaging:Kafka:SaslMechanism"] = "ScramSha512",
            ["Messaging:Kafka:SaslUsername"] = "user",
            ["Messaging:Kafka:SaslPassword"] = "pass",
            ["Messaging:Kafka:Producer:CompressionType"] = "Zstd",
            ["Messaging:Kafka:Consumer:AutoOffsetReset"] = "Latest",
            ["Messaging:Kafka:Properties:socket.keepalive.enable"] = "true",
        });
        var factory = provider.GetRequiredService<KafkaClientConfigFactory>();
        var definition = provider.GetServices<KafkaConsumerDefinition>().Single();

        var producer = factory.CreateProducerConfig();
        var consumer = factory.CreateConsumerConfig(definition);

        Assert.Equal(("b1:9092,b2:9092", SecurityProtocol.SaslSsl, SaslMechanism.ScramSha512, "user"),
            (producer.BootstrapServers, producer.SecurityProtocol!.Value, producer.SaslMechanism!.Value, producer.SaslUsername));
        Assert.Equal((Acks.All, true, CompressionType.Zstd), (producer.Acks!.Value, producer.EnableIdempotence!.Value, producer.CompressionType!.Value));
        Assert.Equal(("orders-api", AutoOffsetReset.Latest, true, false),
            (consumer.GroupId, consumer.AutoOffsetReset!.Value, consumer.EnableAutoCommit!.Value, consumer.EnableAutoOffsetStore!.Value));
        Assert.Contains(producer, p => p.Key == "socket.keepalive.enable" && p.Value == "true");
        Assert.Equal("orders-api", producer.ClientId);
    }

    [Fact]
    public void GroupId_e_StartFrom_do_consumer_tem_prioridade()
    {
        using var provider = TestHost.Build(m => m.UseKafka(k => k.Consume<OrderCreated, RecordingHandler>("orders", c => c
            .GroupId("billing").StartFrom(AutoOffsetReset.Latest))));

        var consumer = provider.GetRequiredService<KafkaClientConfigFactory>()
            .CreateConsumerConfig(provider.GetServices<KafkaConsumerDefinition>().Single());

        Assert.Equal(("billing", AutoOffsetReset.Latest), (consumer.GroupId, consumer.AutoOffsetReset!.Value));
    }

    [Fact]
    public void Topicos_usados_e_dead_letter_sao_criados_com_as_configuracoes_declaradas()
    {
        using var provider = TestHost.Build(m => m.UseKafka(k => k
            .Topic("orders.order-created", t => t.Partitions(6).ReplicationFactor(3).Retention(TimeSpan.FromDays(7)))
            .Topic("customers", t => t.Compacted())
            .Produce<OrderCreated>(p => p.ToTopic("orders.order-created"))
            .Consume<OrderCreated, RecordingHandler>("payments.payment-approved")));

        var specs = provider.GetRequiredService<KafkaTopicManager>().BuildSpecifications().ToDictionary(s => s.Name);

        Assert.Equal(["customers", "orders.order-created", "payments.payment-approved", "payments.payment-approved.dlt"], specs.Keys.Order());
        Assert.Equal((6, (short)3, "604800000"), (specs["orders.order-created"].NumPartitions, specs["orders.order-created"].ReplicationFactor, specs["orders.order-created"].Configs["retention.ms"]));
        Assert.Equal("compact", specs["customers"].Configs["cleanup.policy"]);
        Assert.Equal((-1, (short)-1), (specs["payments.payment-approved"].NumPartitions, specs["payments.payment-approved"].ReplicationFactor));
    }

    [Fact]
    public void Producer_sem_topico_usa_o_nome_do_tipo_em_kebab_case()
    {
        using var provider = TestHost.Build(m => m.UseKafka(k => k.Produce<OrderCreated>()));

        Assert.Equal("order-created", provider.GetServices<BuildingBlocks.Messaging.Transport.ProducerRegistration>().Single().Destination);
    }

    [Fact]
    public void UseAvro_com_tipo_que_nao_e_avro_falha_no_registro()
    {
        var exception = Assert.Throws<InvalidOperationException>(() =>
            TestHost.Build(m => m.UseKafka(k => k.Produce<OrderCreated>(p => p.UseAvro()))));

        Assert.Contains("ISpecificRecord", exception.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void UseAvro_sem_schema_registry_falha_na_validacao()
    {
        using var provider = TestHost.Build(m => m.UseKafka(k => k.Produce<OrderPlacedAvro>(p => p.UseAvro())));

        var exception = Assert.Throws<OptionsValidationException>(() => provider.GetRequiredService<IOptions<KafkaSettings>>().Value);
        Assert.Contains("SchemaRegistry:Url", exception.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task Avro_serializa_no_formato_confluent_e_desserializa_de_volta()
    {
        var registry = FakeSchemaRegistry.Create();
        var serializer = new AvroMessageSerializer(registry, Options.Create(new KafkaSettings()));
        var context = new BuildingBlocks.Messaging.Serialization.MessageSerializationContext("orders.placed", new Dictionary<string, string>());
        var message = new OrderPlacedAvro { OrderId = "o-1", Amount = 42.5 };

        var bytes = await serializer.SerializeAsync(message, context, TestContext.Current.CancellationToken);
        var roundTrip = await serializer.DeserializeAsync<OrderPlacedAvro>(bytes, context, TestContext.Current.CancellationToken);

        Assert.Equal(0, bytes[0]); // magic byte do Confluent wire format
        Assert.Equal(("o-1", 42.5), (roundTrip!.OrderId, roundTrip.Amount));
        Assert.Equal("orders.placed-value", Assert.Single(FakeSchemaRegistry.Subjects(registry)));
    }
}
