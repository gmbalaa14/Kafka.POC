# Kafka SSL Helper, Producer & Consumer Tool

This tool provides three main functionalities:
1. **Fetch CA Certificates** from SSL/TLS endpoints (like Kafka brokers)
2. **Send Messages to Kafka** with SSL and SASL_PLAIN authentication support
3. **Consume Messages from Kafka** with SSL and SASL_PLAIN authentication support

## Features

### 1. CA Certificate Fetching
- Extract CA certificates from any SSL/TLS endpoint
- Support for multiple comma-separated hosts
- Export certificates in PEM format
- Save certificates to file
- Cache certificates for immediate use with Kafka producer/consumer

### 2. Kafka Message Producer
- Send messages to Kafka topics
- Support for SSL (TLS) connections
- Support for SASL_PLAIN authentication
- Combine SSL + SASL_PLAIN (SASL_SSL)
- Use cached or file-based CA certificates
- Custom message keys for partitioning
- Configurable client ID

### 3. Kafka Message Consumer
- Consume messages from Kafka topics in real-time
- Support for SSL (TLS) connections
- Support for SASL_PLAIN authentication
- Combine SSL + SASL_PLAIN (SASL_SSL)
- Use cached or file-based CA certificates
- Configurable consumer group and client ID
- Display message details including partition, offset, and timestamp
- Graceful shutdown with Ctrl+C

## Usage

Run the application:
```bash
dotnet run
```

### Main Menu Options

```
--- Main Menu ---
1. Fetch CA Certificates from host
2. Send message to Kafka (Producer)
3. Consume messages from Kafka (Consumer)
4. Exit
```

### Option 1: Fetch CA Certificates

1. Enter broker URL(s) in format: `host:port`
   - Single broker: `kafka.example.com:9093`
   - Multiple brokers: `broker1:9093,broker2:9093,broker3:9093`

2. View the extracted CA certificates in PEM format

3. Optionally save to file (e.g., `ca-cert.pem`)

4. Certificates are cached in memory for use with Option 2

### Option 2: Send Message to Kafka

The tool will prompt for the following information:

#### Required Configuration:
- **Bootstrap Servers**: Kafka broker addresses (e.g., `localhost:9092`)
- **Topic Name**: Target Kafka topic
- **Message Content**: The message to send

#### Security Configuration:
- **Use SSL?** (y/n): Enable TLS encryption
- **Use SASL_PLAIN?** (y/n): Enable SASL authentication
- **SASL Username**: (if SASL enabled)
- **SASL Password**: (if SASL enabled)

#### CA Certificate Options (if SSL enabled):
- Use cached certificate from Option 1
- Load certificate from file
- Skip certificate (system default)

#### Optional Configuration:
- **Client ID**: Custom producer client ID (default: `kafka-ssl-producer`)
- **Message Key**: Custom partition key (default: auto-generated GUID)

### Example Workflow

#### Scenario 1: SSL + SASL_PLAIN Authentication
```
1. Select Option 1
   - Enter: kafka.example.com:9093
   - Save CA cert to: ca-cert.pem
   
2. Select Option 2
   - Bootstrap Servers: kafka.example.com:9093
   - Topic: test-topic
   - Use SSL: y
   - Use SASL_PLAIN: y
   - Username: admin
   - Password: admin-secret
   - Use cached CA certificate: y
   - Message content: Hello Kafka with SSL!
```

#### Scenario 2: Plain Connection (No Security)
```
Select Option 2
- Bootstrap Servers: localhost:9092
- Topic: test-topic
- Use SSL: n
- Use SASL_PLAIN: n
- Message content: Hello Kafka!
```

#### Scenario 3: SSL Only (No Authentication)
```
Select Option 2
- Bootstrap Servers: kafka.example.com:9093
- Topic: test-topic
- Use SSL: y
- Use SASL_PLAIN: n
- Use cached CA certificate or load from file
- Message content: Hello Kafka with SSL!
```

### Option 3: Consume Messages from Kafka

The tool will prompt for the following information:

#### Required Configuration:
- **Bootstrap Servers**: Kafka broker addresses (e.g., `localhost:9092`)
- **Topic Name**: Target Kafka topic to consume from
- **Consumer Group ID**: Consumer group identifier for offset management

#### Security Configuration:
- **Use SSL?** (y/n): Enable TLS encryption
- **Use SASL_PLAIN?** (y/n): Enable SASL authentication
- **SASL Username**: (if SASL enabled)
- **SASL Password**: (if SASL enabled)

#### CA Certificate Options (if SSL enabled):
- Use cached certificate from Option 1
- Load certificate from file
- Skip certificate (system default)

#### Optional Configuration:
- **Client ID**: Custom consumer client ID (default: `kafka-ssl-consumer`)
- **Auto Offset Reset**: Start from `earliest` or `latest` messages (default: earliest)

#### Consumer Operation:
- Press **Ctrl+C** to stop consuming messages and return to main menu
- Messages are displayed in real-time with full details

### Example Workflow with Consumer

#### Scenario 4: Consume Messages with SSL + SASL_PLAIN
```
1. Select Option 1
   - Enter: kafka.example.com:9093
   - Save CA cert to: ca-cert.pem
   
2. Select Option 3
   - Bootstrap Servers: kafka.example.com:9093
   - Topic: test-topic
   - Consumer Group ID: my-consumer-group
   - Use SSL: y
   - Use SASL_PLAIN: y
   - Username: admin
   - Password: admin-secret
   - Use cached CA certificate: y
   - Auto Offset Reset: earliest
   
   [Consumer starts and displays messages as they arrive]
   [Press Ctrl+C to stop and return to menu]
```

#### Scenario 5: Consume from Plain Kafka
```
Select Option 3
- Bootstrap Servers: localhost:9092
- Topic: test-topic
- Consumer Group ID: test-group
- Use SSL: n
- Use SASL_PLAIN: n
- Auto Offset Reset: latest
```

## Security Protocols

The tool automatically configures the appropriate security protocol based on your choices:

| SSL | SASL_PLAIN | Protocol |
|-----|------------|----------|
| No  | No         | PLAINTEXT |
| No  | Yes        | SASL_PLAINTEXT |
| Yes | No         | SSL |
| Yes | Yes        | SASL_SSL |

## Message Display

### Producer: Message Delivery Confirmation

After successfully sending a message, you'll receive:
- Topic name
- Partition number
- Offset
- Message key
- Timestamp (UTC)

### Consumer: Message Details

Each consumed message displays:
- Topic name
- Partition number
- Offset
- Message key
- Timestamp (UTC)
- Message content
- Receipt time (local)

## Error Handling

The tool provides detailed error messages for:
- Connection failures
- Authentication errors
- SSL/TLS handshake issues
- Invalid configurations
- File I/O errors

## Technical Details

### Dependencies
- **Confluent.Kafka**: Kafka client library
- **MessagePack**: Message serialization (reference to Kafka.Model)
- **.NET 10.0**: Target framework

### Components
- `SslHelpers.cs`: CA certificate extraction logic
- `KafkaProducerService.cs`: Kafka message production with SSL/SASL support
- `KafkaConsumerService.cs`: Kafka message consumption with SSL/SASL support
- `Program.cs`: Interactive console interface

## Notes

- The consumer uses configurable auto-offset reset (earliest or latest)
- Consumer gracefully handles Ctrl+C for clean shutdown
- Temporary PEM files are created when using SSL certificates and are automatically cleaned up
- Consumer group ID enables offset management and parallel consumption across multiple instances
- CA certificates are cached in memory during the application session
- Message keys are auto-generated as GUIDs if not specified
- The tool uses `Acks.All` for message delivery guarantees

## Support

For issues related to:
- Kafka connectivity: Verify broker addresses and network access
- SSL/TLS: Ensure certificates are valid and properly formatted
- SASL: Confirm username/password credentials
- Permissions: Verify Kafka ACLs allow producing to the specified topic
