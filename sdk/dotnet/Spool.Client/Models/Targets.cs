namespace Spool.Client;

public enum PublishTargetKind
{
    Queue,
    Topic
}

public sealed record PublishTarget
{
    public PublishTargetKind Kind { get; }
    public string Name { get; }

    private PublishTarget(PublishTargetKind kind, string name)
    {
        Kind = kind;
        Name = BrokerValue.EntityName(name, nameof(name));
    }

    public static PublishTarget Queue(string name) => new(PublishTargetKind.Queue, name);
    public static PublishTarget Topic(string name) => new(PublishTargetKind.Topic, name);
}

public enum DeliveryTargetKind
{
    Queue,
    Subscription
}

public sealed record DeliveryTarget
{
    private DeliveryTarget(DeliveryTargetKind kind, string name, string? topic)
    {
        Kind = kind;
        Name = name;
        Topic = topic;
    }

    public DeliveryTargetKind Kind { get; }
    public string Name { get; }
    public string? Topic { get; }

    public static DeliveryTarget Queue(string name) =>
        new(DeliveryTargetKind.Queue, BrokerValue.EntityName(name, nameof(name)), null);

    public static DeliveryTarget Subscription(string topic, string subscription) =>
        new(DeliveryTargetKind.Subscription,
            BrokerValue.EntityName(subscription, nameof(subscription)),
            BrokerValue.EntityName(topic, nameof(topic)));
}
