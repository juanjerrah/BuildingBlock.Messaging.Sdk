using System.Diagnostics;
using BuildingBlocks.Messaging.Transport;

namespace BuildingBlocks.Messaging.Diagnostics;

/// <summary>
/// Tracing distribuído (W3C <c>traceparent</c>). Registre a fonte <see cref="SourceName"/> no OpenTelemetry
/// para exportar spans de publish/process.
/// </summary>
public static class MessagingTelemetry
{
    /// <summary>Nome do <see cref="ActivitySource"/>.</summary>
    public const string SourceName = "BuildingBlocks.Messaging";

    private static readonly ActivitySource Source = new(SourceName);

    internal static Activity? StartPublish(string destination, string transport)
    {
        var activity = Source.StartActivity($"{destination} publish", ActivityKind.Producer);
        activity?.SetTag("messaging.system", transport);
        activity?.SetTag("messaging.operation.type", "send");
        activity?.SetTag("messaging.destination.name", destination);
        return activity;
    }

    internal static void Inject(Activity? activity, IDictionary<string, string> headers)
    {
        var context = activity ?? Activity.Current;
        if (context is null)
        {
            return;
        }

        DistributedContextPropagator.Current.Inject(context, headers, static (carrier, name, value) =>
        {
            if (carrier is IDictionary<string, string> target && value is not null)
            {
                target[name] = value;
            }
        });
    }

    /// <summary>
    /// Inicia a activity de processamento continuando o trace do produtor. Sem listener do OpenTelemetry,
    /// cria uma activity simples para que <c>Activity.Current</c> (e o correlation id do BuildingBlocks.Http) siga o mesmo trace.
    /// </summary>
    internal static Activity StartProcess(IncomingMessage message)
    {
        DistributedContextPropagator.Current.ExtractTraceIdAndState(
            message.Headers,
            static (object? carrier, string name, out string? value, out IEnumerable<string>? values) =>
            {
                values = null;
                value = null;
                if (carrier is IReadOnlyDictionary<string, string> headers)
                {
                    headers.TryGetValue(name, out value);
                }
            },
            out var traceParent,
            out var traceState);

        var name = $"{message.Source} process";
        ActivityContext.TryParse(traceParent, traceState, isRemote: true, out var parent);

        var activity = Source.StartActivity(name, ActivityKind.Consumer, parent);
        if (activity is null)
        {
            activity = new Activity(name);
            if (traceParent is not null)
            {
                activity.SetParentId(traceParent);
            }

            activity.Start();
        }

        activity.SetTag("messaging.system", message.Transport);
        activity.SetTag("messaging.operation.type", "process");
        activity.SetTag("messaging.destination.name", message.Source);
        return activity;
    }
}
