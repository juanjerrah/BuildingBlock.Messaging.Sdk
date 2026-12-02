using BuildingBlocks.Messaging.Kafka.Avro;
using Confluent.SchemaRegistry;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Options;

namespace BuildingBlocks.Messaging.Kafka;

internal static class KafkaAvroRegistration
{
    public static void Register(IServiceCollection services)
    {
        if (services.Any(d => d.ServiceType == typeof(AvroMessageSerializer)))
        {
            return;
        }

        services.TryAddSingleton<ISchemaRegistryClient>(sp =>
        {
            var registry = sp.GetRequiredService<IOptions<KafkaSettings>>().Value.SchemaRegistry;
            var config = new SchemaRegistryConfig { Url = registry.Url };
            if (!string.IsNullOrWhiteSpace(registry.BasicAuthUserInfo))
            {
                config.BasicAuthCredentialsSource = AuthCredentialsSource.UserInfo;
                config.BasicAuthUserInfo = registry.BasicAuthUserInfo;
            }

            return new CachedSchemaRegistryClient(config);
        });

        services.TryAddSingleton<AvroMessageSerializer>();
        services.AddOptions<KafkaSettings>()
            .Validate(s => !string.IsNullOrWhiteSpace(s.SchemaRegistry.Url),
                "Messaging:Kafka:SchemaRegistry:Url é obrigatório quando UseAvro() é usado.")
            .Validate(s => !(s.SchemaRegistry.UseLatestVersion && s.SchemaRegistry.AutoRegisterSchemas),
                "Messaging:Kafka:SchemaRegistry: UseLatestVersion exige AutoRegisterSchemas = false.");
    }
}
