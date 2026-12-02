using System.Collections.Concurrent;
using System.Reflection;
using Avro;
using Avro.Specific;
using Confluent.SchemaRegistry;

namespace BuildingBlocks.Messaging.Tests;

/// <summary>Equivalente ao que o avrogen gera a partir de um .avsc.</summary>
public sealed class OrderPlacedAvro : ISpecificRecord
{
#pragma warning disable CA2211, IDE1006, SA1401 // Nome e forma exigidos pelo Avro/Confluent.
    public static Avro.Schema _SCHEMA = Avro.Schema.Parse("""
        {"type":"record","name":"OrderPlacedAvro","namespace":"BuildingBlocks.Messaging.Tests",
         "fields":[{"name":"OrderId","type":"string"},{"name":"Amount","type":"double"}]}
        """);
#pragma warning restore CA2211, IDE1006, SA1401

    public string OrderId { get; set; } = string.Empty;

    public double Amount { get; set; }

    public Avro.Schema Schema => _SCHEMA;

    public object Get(int fieldPos) => fieldPos switch
    {
        0 => OrderId,
        1 => Amount,
        _ => throw new AvroRuntimeException($"Campo inválido: {fieldPos}"),
    };

    public void Put(int fieldPos, object fieldValue)
    {
        switch (fieldPos)
        {
            case 0: OrderId = (string)fieldValue; break;
            case 1: Amount = (double)fieldValue; break;
            default: throw new AvroRuntimeException($"Campo inválido: {fieldPos}");
        }
    }
}

/// <summary>Schema Registry em memória: implementa só o que o serializer Avro usa.</summary>
public class FakeSchemaRegistry : DispatchProxy
{
    private readonly ConcurrentDictionary<int, Confluent.SchemaRegistry.Schema> _byId = new();
    private readonly ConcurrentDictionary<string, int> _subjects = new();
    private int _nextId;

    public static ISchemaRegistryClient Create()
    {
        var proxy = Create<ISchemaRegistryClient, FakeSchemaRegistry>();
        return proxy;
    }

    public static IEnumerable<string> Subjects(ISchemaRegistryClient client) => ((FakeSchemaRegistry)(object)client)._subjects.Keys;

    protected override object? Invoke(MethodInfo? targetMethod, object?[]? args)
    {
        ArgumentNullException.ThrowIfNull(targetMethod);
        args ??= [];

        switch (targetMethod.Name)
        {
            case "get_MaxCachedSchemas":
                return 1000;
            case "get_Config":
                return Enumerable.Empty<KeyValuePair<string, string>>();
            case "ConstructValueSubjectName":
                return $"{args[0]}-value";
            case "ConstructKeySubjectName":
                return $"{args[0]}-key";
            case "RegisterSchemaAsync":
                return Task.FromResult(Register((string)args[0]!, ToSchema(args[1]!)));
            case "RegisterSchemaWithResponseAsync":
            {
                var subject = (string)args[0]!;
                var schema = ToSchema(args[1]!);
                var id = Register(subject, schema);
                return Task.FromResult(new RegisteredSchema(subject, 1, id, schema.SchemaString, schema.SchemaType, schema.References));
            }
            case "GetSchemaIdAsync":
                return Task.FromResult(Register((string)args[0]!, ToSchema(args[1]!)));
            case "GetSchemaAsync" when args.Length == 2 && args[0] is int id:
                return Task.FromResult(_byId[id]);
            case "GetSchemaBySubjectAndIdAsync":
                return Task.FromResult(_byId[(int)args[1]!]);
            case "GetAssociationsByResourceNameAsync":
            {
                // Task<List<Association>> vazio: nenhuma associação de schema configurada.
                var listType = targetMethod.ReturnType.GetGenericArguments()[0];
                var empty = Activator.CreateInstance(listType);
                return typeof(Task).GetMethod(nameof(Task.FromResult))!.MakeGenericMethod(listType).Invoke(null, [empty]);
            }
            default:
                throw new NotSupportedException($"FakeSchemaRegistry não implementa {targetMethod.Name}");
        }
    }

    private static Confluent.SchemaRegistry.Schema ToSchema(object value) =>
        value as Confluent.SchemaRegistry.Schema ?? new Confluent.SchemaRegistry.Schema((string)value, SchemaType.Avro);

    private int Register(string subject, Confluent.SchemaRegistry.Schema schema) =>
        _subjects.GetOrAdd(subject, _ =>
        {
            var id = Interlocked.Increment(ref _nextId);
            _byId[id] = schema;
            return id;
        });
}
