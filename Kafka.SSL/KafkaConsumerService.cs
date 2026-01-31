using Confluent.Kafka;

namespace Kafka.SSL;

/// <summary>
/// Service for consuming messages from Kafka with SSL and SASL authentication support.
/// </summary>
public class KafkaConsumerService
{
    /// <summary>
    /// Configuration for Kafka consumer.
    /// </summary>
    public class KafkaConsumerConfig
    {
        public required string BootstrapServers { get; set; }
        public required string Topic { get; set; }
        public required string GroupId { get; set; }
        public string? Username { get; set; }
        public string? Password { get; set; }
        public bool UseSsl { get; set; }
        public bool UseSaslPlain { get; set; }
        public string? CaPemString { get; set; }
        public string? ClientId { get; set; }
        public AutoOffsetReset AutoOffsetReset { get; set; } = AutoOffsetReset.Earliest;
    }

    /// <summary>
    /// Consumes messages from Kafka with the specified configuration.
    /// </summary>
    /// <param name="config">Kafka consumer configuration.</param>
    /// <param name="cancellationToken">Token to cancel the consumer operation.</param>
    public static void ConsumeMessages(
        KafkaConsumerConfig config,
        CancellationToken cancellationToken)
    {
        var consumerConfig = new ConsumerConfig
        {
            BootstrapServers = config.BootstrapServers,
            GroupId = config.GroupId,
            ClientId = config.ClientId ?? "kafka-ssl-consumer",
            AutoOffsetReset = config.AutoOffsetReset,
            EnableAutoCommit = true,
            EnableAutoOffsetStore = true,
            SessionTimeoutMs = 45000,
            MaxPollIntervalMs = 300000,
            SocketTimeoutMs = 60000,
        };

        // Configure Security Protocol
        if (config is { UseSsl: true, UseSaslPlain: true })
        {
            consumerConfig.SecurityProtocol = SecurityProtocol.SaslSsl;
        }
        else if (config.UseSsl)
        {
            consumerConfig.SecurityProtocol = SecurityProtocol.Ssl;
        }
        else if (config.UseSaslPlain)
        {
            consumerConfig.SecurityProtocol = SecurityProtocol.SaslPlaintext;
        }
        else
        {
            consumerConfig.SecurityProtocol = SecurityProtocol.Plaintext;
        }

        // Configure SASL
        if (config.UseSaslPlain)
        {
            consumerConfig.SaslMechanism = SaslMechanism.Plain;
            consumerConfig.SaslUsername = config.Username;
            consumerConfig.SaslPassword = config.Password;
        }

        // Configure SSL with CA certificate
        if (config.UseSsl && !string.IsNullOrWhiteSpace(config.CaPemString))
        {
            // Pass PEM certificate string directly
            consumerConfig.SslCaPem = config.CaPemString;
        }

        using var consumer = new ConsumerBuilder<string, string>(consumerConfig)
            .SetErrorHandler((_, e) => Console.WriteLine($"Kafka Error: {e.Reason}"))
            .SetLogHandler((_, log) =>
            {
                if (log.Level <= SyslogLevel.Warning)
                {
                    Console.WriteLine($"Kafka Log [{log.Level}]: {log.Message}");
                }
            })
            .Build();

        consumer.Subscribe(config.Topic);
        Console.WriteLine($"✓ Subscribed to topic: {config.Topic}");
        Console.WriteLine("Waiting for messages... (Press Ctrl+C to stop)\n");

        try
        {
            while (!cancellationToken.IsCancellationRequested)
            {
                try
                {
                    var consumeResult = consumer.Consume(cancellationToken);

                    if (consumeResult != null && consumeResult.Message != null)
                    {
                        Console.WriteLine("===========================================");
                        Console.WriteLine($"Message Received at {DateTime.Now:yyyy-MM-dd HH:mm:ss}");
                        Console.WriteLine("===========================================");
                        Console.WriteLine($"Topic:     {consumeResult.Topic}");
                        Console.WriteLine($"Partition: {consumeResult.Partition.Value}");
                        Console.WriteLine($"Offset:    {consumeResult.Offset.Value}");
                        Console.WriteLine($"Key:       {consumeResult.Message.Key ?? "(null)"}");
                        Console.WriteLine($"Timestamp: {consumeResult.Message.Timestamp.UtcDateTime:yyyy-MM-dd HH:mm:ss} UTC");
                        Console.WriteLine($"-------------------------------------------");
                        Console.WriteLine($"Message:");
                        Console.WriteLine($"{consumeResult.Message.Value}");
                        Console.WriteLine("===========================================\n");
                    }
                }
                catch (ConsumeException e)
                {
                    Console.WriteLine($"✗ Consume error: {e.Error.Reason}");
                }
            }
        }
        catch (OperationCanceledException)
        {
            Console.WriteLine("\nConsumer cancelled.");
        }
        finally
        {
            consumer.Close();
            Console.WriteLine("Consumer closed.");
        }
    }
}
