# Kafka Console Producer and Consumer Guide

## Prerequisites
- Kafka and Zookeeper are running
- Kafka broker is available at `localhost:9092`

## 1. Create a Test Topic

First, create a topic named `test-topic`:

```bash
/opt/kafka/bin/kafka-topics.sh --create \
  --topic test-topic \
  --bootstrap-server localhost:9092 \
  --partitions 3 \
  --replication-factor 1
```

### Verify Topic Creation

List all topics:
```bash
/opt/kafka/bin/kafka-topics.sh --list --bootstrap-server localhost:9092
```

Describe the topic:
```bash
/opt/kafka/bin/kafka-topics.sh --describe \
  --topic test-topic \
  --bootstrap-server localhost:9092
```

## 2. Start Console Consumer

Open a **new terminal** and start the consumer:

```bash
/opt/kafka/bin/kafka-console-consumer.sh \
  --topic test-topic \
  --bootstrap-server localhost:9092 \
  --from-beginning
```

**Options explained:**
- `--from-beginning`: Read all messages from the start (omit to read only new messages)
- `--topic`: Topic name to consume from

The consumer will wait for incoming messages.

## 3. Start Console Producer

Open **another terminal** and start the producer:

```bash
/opt/kafka/bin/kafka-console-producer.sh \
  --topic test-topic \
  --bootstrap-server localhost:9092
```

Once started, you can type messages line by line:
```
> Hello Kafka!
> This is my first message
> Testing 123
```

Press `Ctrl+C` to exit the producer.

## 4. Advanced Producer Options

### Producer with Keys

Send messages with keys (useful for partitioning):

```bash
/opt/kafka/bin/kafka-console-producer.sh \
  --topic test-topic \
  --bootstrap-server localhost:9092 \
  --property "parse.key=true" \
  --property "key.separator=:"
```

Then send messages in format `key:value`:
```
> user1:Hello from user1
> user2:Hello from user2
> user1:Another message from user1
```

### Producer with Properties

Add custom properties:

```bash
/opt/kafka/bin/kafka-console-producer.sh \
  --topic test-topic \
  --bootstrap-server localhost:9092 \
  --property "compression.type=gzip" \
  --property "batch.size=16384"
```

## 5. Advanced Consumer Options

### Consumer with Keys

Display both keys and values:

```bash
/opt/kafka/bin/kafka-console-consumer.sh \
  --topic test-topic \
  --bootstrap-server localhost:9092 \
  --from-beginning \
  --property "print.key=true" \
  --property "key.separator=:"
```

### Consumer Group

Create a consumer group:

```bash
/opt/kafka/bin/kafka-console-consumer.sh \
  --topic test-topic \
  --bootstrap-server localhost:9092 \
  --group my-consumer-group \
  --from-beginning
```

### Consumer with Offset and Partition Info

Show metadata with each message:

```bash
/opt/kafka/bin/kafka-console-consumer.sh \
  --topic test-topic \
  --bootstrap-server localhost:9092 \
  --from-beginning \
  --property "print.timestamp=true" \
  --property "print.key=true" \
  --property "print.value=true" \
  --property "print.partition=true" \
  --property "print.offset=true"
```

### Consumer from Specific Partition

Consume from a specific partition:

```bash
/opt/kafka/bin/kafka-console-consumer.sh \
  --topic test-topic \
  --bootstrap-server localhost:9092 \
  --partition 0 \
  --from-beginning
```

### Consumer with Max Messages

Consume only a specific number of messages:

```bash
/opt/kafka/bin/kafka-console-consumer.sh \
  --topic test-topic \
  --bootstrap-server localhost:9092 \
  --from-beginning \
  --max-messages 10
```

## 6. Consumer Group Management

### List Consumer Groups

```bash
/opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 \
  --list
```

### Describe Consumer Group

```bash
/opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 \
  --group my-consumer-group \
  --describe
```

### Reset Consumer Group Offsets

Reset to earliest:
```bash
/opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 \
  --group my-consumer-group \
  --topic test-topic \
  --reset-offsets \
  --to-earliest \
  --execute
```

Reset to latest:
```bash
/opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 \
  --group my-consumer-group \
  --topic test-topic \
  --reset-offsets \
  --to-latest \
  --execute
```

## 7. Test Scenarios

### Scenario 1: Basic Message Flow
1. Start consumer in Terminal 1
2. Start producer in Terminal 2
3. Type messages in producer
4. Observe messages appearing in consumer

### Scenario 2: Multiple Consumers (Load Balancing)
1. Start consumer with group `test-group` in Terminal 1
2. Start another consumer with same group in Terminal 2
3. Start producer in Terminal 3
4. Send messages - they'll be distributed across consumers

### Scenario 3: Message Replay
1. Send messages with producer
2. Stop the consumer
3. Start consumer with `--from-beginning`
4. All messages will be replayed

### Scenario 4: Partitioning by Key
1. Start consumer showing keys and partitions
2. Send messages with same key multiple times
3. Observe that messages with same key go to same partition

## 8. Cleanup

### Delete Topic

```bash
/opt/kafka/bin/kafka-topics.sh --delete \
  --topic test-topic \
  --bootstrap-server localhost:9092
```

### Delete Consumer Group

```bash
/opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 \
  --group my-consumer-group \
  --delete
```

## 9. Troubleshooting

### Check Broker Status
```bash
/opt/kafka/bin/kafka-broker-api-versions.sh --bootstrap-server localhost:9092
```

### View Broker Logs
```bash
tail -f /opt/kafka/logs/server.log
```

### Check Topic Configuration
```bash
/opt/kafka/bin/kafka-configs.sh \
  --bootstrap-server localhost:9092 \
  --entity-type topics \
  --entity-name test-topic \
  --describe
```

## Tips

1. **Always start consumer before producer** if you want to see messages in real-time
2. Use **consumer groups** for scalable message processing
3. Use **keys** for maintaining message order within partitions
4. Monitor **consumer lag** to ensure consumers are keeping up
5. Use `Ctrl+C` to gracefully stop producer/consumer
