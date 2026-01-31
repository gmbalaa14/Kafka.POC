using Confluent.Kafka;
using Kafka.Model;
using MessagePack;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

Console.WriteLine("Kafka Consumer Starting...");

var hostBuilder = Host.CreateDefaultBuilder(args)
    .ConfigureServices(services =>
    {
        // Register your services here
        services.AddSingleton<MessageKafkaConsumer>();
        services.AddHostedService<KafkaConsumerService>();
    });

var host = hostBuilder.Build();

try
{
    await host.RunAsync();
}
catch (Exception ex)
{
    Console.WriteLine($"Application error: {ex.Message}");
}

// Kafka Consumer Service (Background Service)
public class KafkaConsumerService(IServiceProvider serviceProvider) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        using var scope = serviceProvider.CreateScope();
        var consumer = scope.ServiceProvider.GetRequiredService<MessageKafkaConsumer>();

        await consumer.StartAsync(stoppingToken);
    }
}

// Kafka Consumer Implementation
public class MessageKafkaConsumer
{
    private readonly IConsumer<string, byte[]> _consumer;

    public MessageKafkaConsumer()
    {
        // Kafka consumer configuration
        var consumerConfig = new ConsumerConfig
        {
            BootstrapServers = "192.168.0.55:9092,192.168.0.55:9094,192.168.0.55:9096",
            GroupId = "my-consumer-group", // Equivalent to a queue name in RabbitMQ
            ClientId = "my-consumer-client",

            // Authentication (if required)
            //SecurityProtocol = SecurityProtocol.Plaintext,
                
            SecurityProtocol = SecurityProtocol.SaslPlaintext,
            SaslMechanism = SaslMechanism.Plain,
            SaslUsername = "admin",
            SaslPassword = "admin-secret",

            // Consumer behavior settings
            AutoOffsetReset = AutoOffsetReset.Earliest, // Start from the beginning if no offset
            EnableAutoCommit = false, // Manual commit for better control

            // Session and heartbeat settings
            SessionTimeoutMs = 30000,
            HeartbeatIntervalMs = 10000,

            // Performance settings
            FetchMinBytes = 1024,
            FetchWaitMaxMs = 500,

            // Connection settings
            SocketTimeoutMs = 60000
        };

        _consumer = new ConsumerBuilder<string, byte[]>(consumerConfig)
            .SetErrorHandler((_, e) => Console.WriteLine($"Consumer error: {e.Reason}"))
            .SetLogHandler((_, log) => Console.WriteLine($"Consumer log: {log.Message}"))
            .Build();
    }

    public async Task StartAsync(CancellationToken cancellationToken)
    {
        const string topicName = "asset.metadata"; // Equivalent to your endpoint name

        try
        {
            _consumer.Subscribe(topicName);
            Console.WriteLine($"Subscribed to topic: {topicName}");

            while (!cancellationToken.IsCancellationRequested)
            {
                try
                {
                    var consumeResult = _consumer.Consume(cancellationToken);

                    if (consumeResult?.Message != null)
                    {
                        await ProcessMessageAsync(consumeResult);

                        // Commit the offset after successful processing
                        _consumer.Commit(consumeResult);
                    }
                }
                catch (ConsumeException ex)
                {
                    Console.WriteLine($"Consume error occurred: {ex.Message}");

                    // Implement retry logic similar to your MassTransit configuration
                    await HandleConsumeErrorAsync(ex);
                }
                catch (OperationCanceledException)
                {
                    Console.WriteLine("Consumer operation cancelled");
                    break;
                }
                catch (Exception ex)
                {
                    Console.WriteLine($"Unexpected error in consumer loop: {ex.Message}");

                    // Add delay before retrying to prevent tight error loops
                    await Task.Delay(5000, cancellationToken);
                }
            }
        }
        finally
        {
            _consumer.Close();
            _consumer.Dispose();
            Console.WriteLine("Kafka consumer closed");
        }
    }

    private async Task ProcessMessageAsync(ConsumeResult<string, byte[]> consumeResult)
    {
        try
        {
            // Deserialize the message using MessagePack (matching your producer)
            var message = MessagePackSerializer.Deserialize<Message>(consumeResult.Message.Value);

            // Process the message (equivalent to your original Consume method)
            Console.WriteLine($"Message Received - Id: {message.Id}, Content: {message.Content ?? "null"}");
            await Task.Delay(100);

            //Console.WriteLine($"Successfully processed message from partition {consumeResult.Partition} at offset {consumeResult.Offset}");
        }
        catch (Exception ex)
        {
            Console.WriteLine($"Error occurred while processing message from partition {consumeResult.Partition} at offset {consumeResult.Offset}: {ex.Message}");
            throw; // Re-throw to trigger retry logic
        }
    }

    private async Task HandleConsumeErrorAsync(ConsumeException ex)
    {
        // Implement retry logic similar to your MassTransit configuration
        // You can implement exponential backoff here

        const int maxRetryAttempts = 5;
        const int minRetryIntervalMs = 5000;
        const int maxRetryIntervalMs = 30000;
        const int retryIntervalMs = 1000;

        for (int attempt = 1; attempt <= maxRetryAttempts; attempt++)
        {
            try
            {
                Console.WriteLine($"Retry attempt {attempt} of {maxRetryAttempts} for consume error: {ex.Error.Reason}");

                // Exponential backoff calculation
                var delay = Math.Min(minRetryIntervalMs * Math.Pow(2, attempt - 1) + retryIntervalMs, maxRetryIntervalMs);
                await Task.Delay(TimeSpan.FromMilliseconds(delay));

                // You could implement specific retry logic here
                break;
            }
            catch (Exception retryEx)
            {
                Console.WriteLine($"Retry attempt {attempt} failed: {retryEx.Message}");

                if (attempt == maxRetryAttempts)
                {
                    Console.WriteLine("All retry attempts exhausted for consume error");
                    throw;
                }
            }
        }
    }
}