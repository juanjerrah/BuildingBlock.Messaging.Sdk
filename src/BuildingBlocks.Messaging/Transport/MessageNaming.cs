using System.Text;

namespace BuildingBlocks.Messaging.Transport;

/// <summary>Convenções de nomes usadas quando o destino não é informado.</summary>
public static class MessageNaming
{
    /// <summary>Nome do contrato enviado no header <c>message-type</c> (nome do tipo, sem namespace).</summary>
    public static string MessageTypeName(Type messageType)
    {
        ArgumentNullException.ThrowIfNull(messageType);
        return messageType.Name;
    }

    /// <summary>Converte o nome do tipo para kebab-case: <c>OrderCreated</c> → <c>order-created</c>.</summary>
    public static string KebabCase(Type messageType)
    {
        ArgumentNullException.ThrowIfNull(messageType);

        var name = messageType.Name;
        var builder = new StringBuilder(name.Length + 8);

        for (var i = 0; i < name.Length; i++)
        {
            var c = name[i];
            if (char.IsUpper(c))
            {
                var previousIsLower = i > 0 && (char.IsLower(name[i - 1]) || char.IsDigit(name[i - 1]));
                var nextIsLower = i + 1 < name.Length && char.IsLower(name[i + 1]);
                if (i > 0 && (previousIsLower || (nextIsLower && char.IsUpper(name[i - 1]))))
                {
                    builder.Append('-');
                }

                builder.Append(char.ToLowerInvariant(c));
            }
            else
            {
                builder.Append(c);
            }
        }

        return builder.ToString();
    }
}
