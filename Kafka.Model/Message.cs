using MessagePack;

namespace Kafka.Model;

[MessagePackObject]
public class Message
{
    [Key(0)]
    public int Id { get; init; }

    [Key(1)]
    public string? Content { get; init; }
}
