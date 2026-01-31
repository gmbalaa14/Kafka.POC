using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Kafka.Model;
using MessagePack;
using System.Text;

// See https://aka.ms/new-console-template for more information
Console.WriteLine("Kafka Producer Starting...");

var kafkaConfig = new ProducerConfig
{
    BootstrapServers = "192.168.0.55:9092,192.168.0.55:9094,192.168.0.55:9096",
    ClientId = "my-producer-client",

    // Authentication (if required) - equivalent to Username/Password
    // SecurityProtocol = SecurityProtocol.Plaintext,
    
    SecurityProtocol = SecurityProtocol.SaslPlaintext,
    SaslMechanism = SaslMechanism.Plain,
    SaslUsername = "admin",
    SaslPassword = "admin-secret",

    Acks = Acks.All, // Equivalent to durable messages in RabbitMQ
    RetryBackoffMs = 1000,
    MessageTimeoutMs = 300000,

    RequestTimeoutMs = 30000,
    MetadataMaxAgeMs = 300000,
    SocketTimeoutMs = 60000,

    CompressionType = CompressionType.Snappy
};

// Create the producer
using var producer = new ProducerBuilder<string, byte[]>(kafkaConfig)
    .SetErrorHandler((_, e) => Console.WriteLine($"Error: {e.Reason}"))
    .SetLogHandler((_, log) => Console.WriteLine($"Log: {log.Message}"))
    .Build();

Console.WriteLine("Kafka Producer initialized successfully");

// Create a test topic
try
{
    var adminConfig = new AdminClientConfig
    {
        BootstrapServers = kafkaConfig.BootstrapServers,
        SecurityProtocol = SecurityProtocol.SaslPlaintext,
        SaslMechanism = SaslMechanism.Plain,
        SaslUsername = "admin",
        SaslPassword = "admin-secret"
    };

    using var adminClient = new AdminClientBuilder(adminConfig).Build();

    var topicName = "asset.metadata";

    // Check if a topic exists, create if it doesn't
    var metadata = adminClient.GetMetadata(TimeSpan.FromSeconds(10));
    var topicExists = metadata.Topics.Any(t => t.Topic == topicName);

    if (!topicExists)
    {
        Console.WriteLine($"Creating topic: {topicName}");
        await adminClient.CreateTopicsAsync([
            new TopicSpecification
            {
                Name = topicName,
                NumPartitions = 3,
                ReplicationFactor = 3
            }
        ]);
        Console.WriteLine($"Topic {topicName} created successfully");
    }
    else
    {
        Console.WriteLine($"Topic {topicName} already exists");
    }
}
catch (Exception ex)
{
    Console.WriteLine($"Topic creation error: {ex.Message}");
}

// Setup cancellation token for graceful shutdown
using var cts = new CancellationTokenSource();

// Handle Ctrl+C for graceful shutdown
Console.CancelKeyPress += (_, e) =>
{
    e.Cancel = true;
    cts.Cancel();
    Console.WriteLine("\nShutdown requested...");
};

Console.WriteLine("Starting message production (Press Ctrl+C to stop)...");
Console.WriteLine("Sending messages every 5 seconds...");

var messageId = 1;

// Continuous loop to send messages every 5 seconds
try
{
    while (!cts.Token.IsCancellationRequested)
    {
        try
        {
            // Create a message object using your Message class
            var message = new Message 
            { 
                Id = messageId++, 
                Content = $"Hello Kafka! Message #{messageId - 1}"
            };

            // Serialize using MessagePack (equivalent to your UseMessagePackSerializer)
            var messageBytes = MessagePackSerializer.Serialize(message);

            var kafkaMessage = new Message<string, byte[]>
            {
                Key = "test-message", // Optional: message key for partitioning //If we use the same key, messages will go to the same partition and ensure order
                Value = messageBytes,
                Headers = new Headers
                {
                    { "MessageType", Encoding.UTF8.GetBytes(message.GetType().Name) },
                    { "Timestamp", Encoding.UTF8.GetBytes(DateTime.Now.ToString("O")) },
                    { "MessageId", Encoding.UTF8.GetBytes(message.Id.ToString()) }
                }
            };

            // Send the message
            var deliveryResult = await producer.ProduceAsync("asset.metadata", kafkaMessage, cts.Token);

            Console.WriteLine($"[{DateTime.Now:HH:mm:ss}] Message {message.Id} delivered to partition {deliveryResult.Partition} at offset {deliveryResult.Offset}");
        }
        catch (ProduceException<string, byte[]> ex)
        {
            Console.WriteLine($"[{DateTime.Now:HH:mm:ss}] Failed to deliver message: {ex.Error.Reason}");
            Console.WriteLine($"Error Code: {ex.Error.Code}");
        }
        catch (OperationCanceledException)
        {
            // Expected when cancellation is requested
            break;
        }
        catch (Exception ex)
        {
            Console.WriteLine($"[{DateTime.Now:HH:mm:ss}] General error: {ex.Message}");
        }

        // Wait for 5 seconds before sending the next message
        try
        {
            await Task.Delay(5000, cts.Token);
        }
        catch (OperationCanceledException)
        {
            // Expected when cancellation is requested during delay
            break;
        }
    }
}
catch (OperationCanceledException)
{
    // Expected when the operation is canceled
    Console.WriteLine("Message production cancelled.");
}

// Flush any remaining messages before shutdown
Console.WriteLine("Flushing remaining messages...");
producer.Flush(TimeSpan.FromSeconds(15));

Console.WriteLine("Kafka Producer finished");