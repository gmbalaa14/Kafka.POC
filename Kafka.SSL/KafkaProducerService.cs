using Confluent.Kafka;

namespace Kafka.SSL;

/// <summary>
/// Service for producing messages to Kafka with SSL and SASL authentication support.
/// </summary>
public class KafkaProducerService
{
    /// <summary>
    /// Configuration for Kafka producer.
    /// </summary>
    public class KafkaProducerConfig
    {
        public required string BootstrapServers { get; set; }
        public required string Topic { get; set; }
        public string? Username { get; set; }
        public string? Password { get; set; }
        public bool UseSsl { get; set; }
        public bool UseSaslPlain { get; set; }
        public string? CaPemString { get; set; }
        public string? ClientId { get; set; }
    }

    /// <summary>
    /// Sends a message to Kafka with the specified configuration.
    /// </summary>
    /// <param name="config">Kafka producer configuration.</param>
    /// <param name="message">The message to send.</param>
    /// <param name="key">Optional message key for partitioning.</param>
    /// <returns>The delivery result containing metadata about the sent message.</returns>
    public static async Task<DeliveryResult<string, string>> SendMessageAsync(
        KafkaProducerConfig config, 
        string message, 
        string? key = null)
    {
        var producerConfig = new ProducerConfig
        {
            BootstrapServers = config.BootstrapServers,
            ClientId = config.ClientId ?? "kafka-ssl-producer",
            Acks = Acks.All,
            RetryBackoffMs = 1000,
            MessageTimeoutMs = 300000,
            RequestTimeoutMs = 30000,
            SocketTimeoutMs = 60000,
        };

        // Configure Security Protocol
        if (config is { UseSsl: true, UseSaslPlain: true })
        {
            producerConfig.SecurityProtocol = SecurityProtocol.SaslSsl;
        }
        else if (config.UseSsl)
        {
            producerConfig.SecurityProtocol = SecurityProtocol.Ssl;
        }
        else if (config.UseSaslPlain)
        {
            producerConfig.SecurityProtocol = SecurityProtocol.SaslPlaintext;
        }
        else
        {
            producerConfig.SecurityProtocol = SecurityProtocol.Plaintext;
        }

        // Configure SASL
        if (config.UseSaslPlain)
        {
            producerConfig.SaslMechanism = SaslMechanism.Plain;
            producerConfig.SaslUsername = config.Username;
            producerConfig.SaslPassword = config.Password;
        }

        // Configure SSL with CA certificate
        if (config.UseSsl && !string.IsNullOrWhiteSpace(config.CaPemString))
        {
            // Pass PEM certificate string directly
            producerConfig.SslCaPem = config.CaPemString;
        }

        using var producer = new ProducerBuilder<string, string>(producerConfig)
            .SetErrorHandler((_, e) => Console.WriteLine($"Kafka Error: {e.Reason}"))
            .SetLogHandler((_, log) => 
            {
                if (log.Level <= SyslogLevel.Warning)
                {
                    Console.WriteLine($"Kafka Log [{log.Level}]: {log.Message}");
                }
            })
            .Build();

        var deliveryResult = await producer.ProduceAsync(
            config.Topic,
            new Message<string, string>
            {
                Key = key ?? Guid.NewGuid().ToString(),
                Value = message
            });

        return deliveryResult;
    }

    /// <summary>
    /// Sends multiple messages to Kafka with the specified configuration.
    /// </summary>
    /// <param name="config">Kafka producer configuration.</param>
    /// <param name="messages">Dictionary of messages where key is the partition key and value is the message content.</param>
    /// <returns>List of delivery results for all sent messages.</returns>
    public static async Task<List<DeliveryResult<string, string>>> SendMessagesAsync(
        KafkaProducerConfig config,
        Dictionary<string, string> messages)
    {
        var results = new List<DeliveryResult<string, string>>();

        foreach (var kvp in messages)
        {
            var result = await SendMessageAsync(config, kvp.Value, kvp.Key);
            results.Add(result);
        }

        return results;
    }
}
