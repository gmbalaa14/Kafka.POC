// See https://aka.ms/new-console-template for more information

using Kafka.SSL;

Console.WriteLine("===========================================");
Console.WriteLine("   Kafka SSL Helper & Producer Tool");
Console.WriteLine("===========================================\n");

bool continueProcessing = true;
string? cachedPemCertificates = null;

while (continueProcessing)
{
    // Display menu
    Console.WriteLine("\n--- Main Menu ---");
    Console.WriteLine("1. Fetch CA Certificates from host");
    Console.WriteLine("2. Send message to Kafka (Producer)");
    Console.WriteLine("3. Consume messages from Kafka (Consumer)");
    Console.WriteLine("4. Exit");
    Console.Write("\nSelect an option (1-4): ");

    var choice = Console.ReadLine()?.Trim();

    switch (choice)
    {
        case "1":
            cachedPemCertificates = await FetchCaCertificatesAsync();
            break;

        case "2":
            await SendKafkaMessageAsync(cachedPemCertificates);
            break;

        case "3":
            await ConsumeKafkaMessagesAsync(cachedPemCertificates);
            break;

        case "4":
            continueProcessing = false;
            break;

        default:
            Console.WriteLine("Invalid option. Please select 1, 2, 3, or 4.");
            break;
    }
}

Console.WriteLine("\nThank you for using Kafka SSL Helper & Producer Tool. Goodbye!");

// Function to fetch CA certificates
static async Task<string?> FetchCaCertificatesAsync()
{
    Console.WriteLine("\n=== Fetch CA Certificates ===");
    Console.WriteLine("Enter broker URL(s) in format 'host:port'");
    Console.WriteLine("For multiple brokers, use comma-separated values (e.g., 'broker1:9093,broker2:9093')");
    Console.Write("Broker URL: ");

    var brokerUrl = Console.ReadLine();

    if (string.IsNullOrWhiteSpace(brokerUrl))
    {
        Console.WriteLine("Error: Broker URL cannot be empty.");
        return null;
    }

    try
    {
        Console.WriteLine($"\nFetching CA certificates from: {brokerUrl}");
        
        var pemCertificates = await SslHelpers.GetCaCertificatesInPemFormatAsync(brokerUrl);
        
        Console.WriteLine("\n--- CA Certificates (PEM Format) ---");
        Console.WriteLine(pemCertificates);
        
        if (string.IsNullOrEmpty(pemCertificates))
        {
            Console.WriteLine("No CA certificates found in the certificate chain.");
            return null;
        }
        
        // Ask if user wants to save to file
        Console.Write("\nDo you want to save the certificates to a file? (y/n): ");
        var saveResponse = Console.ReadLine()?.Trim().ToLower();
        
        if (saveResponse == "y" || saveResponse == "yes")
        {
            Console.Write("Enter the file path (e.g., ca-certificates.pem): ");
            var filePath = Console.ReadLine()?.Trim();
            
            if (!string.IsNullOrWhiteSpace(filePath))
            {
                try
                {
                    await File.WriteAllTextAsync(filePath, pemCertificates);
                    Console.WriteLine($"✓ Certificates saved successfully to: {filePath}");
                }
                catch (Exception fileEx)
                {
                    Console.WriteLine($"✗ Error saving file: {fileEx.Message}");
                }
            }
            else
            {
                Console.WriteLine("Invalid file path. Skipping save.");
            }
        }

        Console.WriteLine("\n✓ CA Certificates cached for Kafka producer usage.");
        return pemCertificates;
    }
    catch (Exception ex)
    {
        Console.WriteLine($"\n✗ Error: {ex.Message}");
        return null;
    }
}

// Function to send Kafka message
static async Task SendKafkaMessageAsync(string? cachedPem)
{
    Console.WriteLine("\n=== Send Message to Kafka ===");
    
    // Get Kafka configuration from user
    Console.Write("Kafka Bootstrap Servers (e.g., localhost:9092): ");
    var bootstrapServers = Console.ReadLine()?.Trim();
    if (string.IsNullOrWhiteSpace(bootstrapServers))
    {
        Console.WriteLine("✗ Bootstrap servers cannot be empty.");
        return;
    }

    Console.Write("Topic name: ");
    var topic = Console.ReadLine()?.Trim();
    if (string.IsNullOrWhiteSpace(topic))
    {
        Console.WriteLine("✗ Topic name cannot be empty.");
        return;
    }

    Console.Write("Use SSL? (y/n): ");
    var useSsl = Console.ReadLine()?.Trim().ToLower() == "y";

    Console.Write("Use SASL_PLAIN authentication? (y/n): ");
    var useSaslPlain = Console.ReadLine()?.Trim().ToLower() == "y";

    string? username = null;
    string? password = null;

    if (useSaslPlain)
    {
        Console.Write("SASL Username: ");
        username = Console.ReadLine()?.Trim();
        
        Console.Write("SASL Password: ");
        password = Console.ReadLine()?.Trim();
    }

    string? pemToUse = null;
    if (useSsl)
    {
        if (!string.IsNullOrWhiteSpace(cachedPem))
        {
            Console.Write($"Use cached CA certificate? (y/n): ");
            var useCached = Console.ReadLine()?.Trim().ToLower() == "y";
            if (useCached)
            {
                pemToUse = cachedPem;
                Console.WriteLine("✓ Using cached CA certificate.");
            }
        }

        if (string.IsNullOrWhiteSpace(pemToUse))
        {
            Console.Write("Enter CA certificate PEM file path (or press Enter to skip): ");
            var pemFilePath = Console.ReadLine()?.Trim();
            
            if (!string.IsNullOrWhiteSpace(pemFilePath) && File.Exists(pemFilePath))
            {
                try
                {
                    pemToUse = await File.ReadAllTextAsync(pemFilePath);
                    Console.WriteLine("✓ CA certificate loaded from file.");
                }
                catch (Exception ex)
                {
                    Console.WriteLine($"✗ Error reading PEM file: {ex.Message}");
                }
            }
        }
    }

    Console.Write("\nClient ID (press Enter for default): ");
    var clientId = Console.ReadLine()?.Trim();

    Console.Write("Message key (press Enter for auto-generated): ");
    var messageKey = Console.ReadLine()?.Trim();

    Console.Write("Message content: ");
    var messageContent = Console.ReadLine();

    if (string.IsNullOrWhiteSpace(messageContent))
    {
        Console.WriteLine("✗ Message content cannot be empty.");
        return;
    }

    // Create producer configuration
    var config = new KafkaProducerService.KafkaProducerConfig
    {
        BootstrapServers = bootstrapServers,
        Topic = topic,
        Username = username,
        Password = password,
        UseSsl = useSsl,
        UseSaslPlain = useSaslPlain,
        CaPemString = pemToUse,
        ClientId = string.IsNullOrWhiteSpace(clientId) ? null : clientId
    };

    try
    {
        Console.WriteLine("\nSending message to Kafka...");
        
        var result = await KafkaProducerService.SendMessageAsync(
            config, 
            messageContent, 
            string.IsNullOrWhiteSpace(messageKey) ? null : messageKey);

        Console.WriteLine("\n✓ Message sent successfully!");
        Console.WriteLine($"  Topic: {result.Topic}");
        Console.WriteLine($"  Partition: {result.Partition.Value}");
        Console.WriteLine($"  Offset: {result.Offset.Value}");
        Console.WriteLine($"  Key: {result.Key}");
        Console.WriteLine($"  Timestamp: {result.Timestamp.UtcDateTime}");
    }
    catch (Exception ex)
    {
        Console.WriteLine($"\n✗ Error sending message: {ex.Message}");
        if (ex.InnerException != null)
        {
            Console.WriteLine($"  Inner Exception: {ex.InnerException.Message}");
        }
    }
}

// Function to consume Kafka messages
static async Task ConsumeKafkaMessagesAsync(string? cachedPem)
{
    Console.WriteLine("\n=== Consume Messages from Kafka ===");
    
    // Get Kafka configuration from user
    Console.Write("Kafka Bootstrap Servers (e.g., localhost:9092): ");
    var bootstrapServers = Console.ReadLine()?.Trim();
    if (string.IsNullOrWhiteSpace(bootstrapServers))
    {
        Console.WriteLine("✗ Bootstrap servers cannot be empty.");
        return;
    }

    Console.Write("Topic name: ");
    var topic = Console.ReadLine()?.Trim();
    if (string.IsNullOrWhiteSpace(topic))
    {
        Console.WriteLine("✗ Topic name cannot be empty.");
        return;
    }

    Console.Write("Consumer Group ID: ");
    var groupId = Console.ReadLine()?.Trim();
    if (string.IsNullOrWhiteSpace(groupId))
    {
        Console.WriteLine("✗ Group ID cannot be empty.");
        return;
    }

    Console.Write("Use SSL? (y/n): ");
    var useSsl = Console.ReadLine()?.Trim().ToLower() == "y";

    Console.Write("Use SASL_PLAIN authentication? (y/n): ");
    var useSaslPlain = Console.ReadLine()?.Trim().ToLower() == "y";

    string? username = null;
    string? password = null;

    if (useSaslPlain)
    {
        Console.Write("SASL Username: ");
        username = Console.ReadLine()?.Trim();
        
        Console.Write("SASL Password: ");
        password = Console.ReadLine()?.Trim();
    }

    string? pemToUse = null;
    if (useSsl)
    {
        if (!string.IsNullOrWhiteSpace(cachedPem))
        {
            Console.Write($"Use cached CA certificate? (y/n): ");
            var useCached = Console.ReadLine()?.Trim().ToLower() == "y";
            if (useCached)
            {
                pemToUse = cachedPem;
                Console.WriteLine("✓ Using cached CA certificate.");
            }
        }

        if (string.IsNullOrWhiteSpace(pemToUse))
        {
            Console.Write("Enter CA certificate PEM file path (or press Enter to skip): ");
            var pemFilePath = Console.ReadLine()?.Trim();
            
            if (!string.IsNullOrWhiteSpace(pemFilePath) && File.Exists(pemFilePath))
            {
                try
                {
                    pemToUse = await File.ReadAllTextAsync(pemFilePath);
                    Console.WriteLine("✓ CA certificate loaded from file.");
                }
                catch (Exception ex)
                {
                    Console.WriteLine($"✗ Error reading PEM file: {ex.Message}");
                }
            }
        }
    }

    Console.Write("\nClient ID (press Enter for default): ");
    var clientId = Console.ReadLine()?.Trim();

    Console.Write("Auto Offset Reset (earliest/latest, press Enter for earliest): ");
    var offsetResetInput = Console.ReadLine()?.Trim().ToLower();
    var autoOffsetReset = offsetResetInput == "latest" 
        ? Confluent.Kafka.AutoOffsetReset.Latest 
        : Confluent.Kafka.AutoOffsetReset.Earliest;

    // Create consumer configuration
    var config = new KafkaConsumerService.KafkaConsumerConfig
    {
        BootstrapServers = bootstrapServers,
        Topic = topic,
        GroupId = groupId,
        Username = username,
        Password = password,
        UseSsl = useSsl,
        UseSaslPlain = useSaslPlain,
        CaPemString = pemToUse,
        ClientId = string.IsNullOrWhiteSpace(clientId) ? null : clientId,
        AutoOffsetReset = autoOffsetReset
    };

    CancellationTokenSource? cts = null;
    
    try
    {
        Console.WriteLine("\nStarting Kafka consumer...");
        Console.WriteLine("Press Ctrl+C to stop consuming messages.\n");
        
        // Create a cancellation token source for graceful shutdown
        cts = new CancellationTokenSource();
        var localCts = cts; // Capture in local variable
        
        // Handle Ctrl+C
        void OnCancelKeyPress(object? sender, ConsoleCancelEventArgs e)
        {
            e.Cancel = true; // Prevent the process from terminating immediately
            try
            {
                localCts.Cancel();
            }
            catch (ObjectDisposedException)
            {
                // Ignore if already disposed
            }
            Console.CancelKeyPress -= OnCancelKeyPress;
        }
        
        Console.CancelKeyPress += OnCancelKeyPress;

        await Task.Run(() => KafkaConsumerService.ConsumeMessages(config, cts.Token));
    }
    catch (Exception ex)
    {
        Console.WriteLine($"\n✗ Error consuming messages: {ex.Message}");
        if (ex.InnerException != null)
        {
            Console.WriteLine($"  Inner Exception: {ex.InnerException.Message}");
        }
    }
    finally
    {
        cts?.Dispose();
    }
}

