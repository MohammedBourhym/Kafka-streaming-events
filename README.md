# TP KAFKA

## 1. Apache Kafka Setup and Testing Guide
This part outlines the steps to install, configure, and test Apache Kafka 3.7.0 on Linux.

---

### 1. Download Kafka

Download and extract Kafka 3.7.0:

```bash
cd /opt
sudo wget https://archive.apache.org/dist/kafka/3.7.0/kafka_2.13-3.7.0.tgz
sudo tar -xvzf kafka_2.13-3.7.0.tgz
sudo mv kafka_2.13-3.7.0 kafka
sudo chown -R $USER:$USER /opt/kafka
```

![Kafka download and extraction](./screens/kafka%20download.png)


Verify installation:

```bash
ls /opt/kafka
```

**Output:**
```
bin  config  libs  LICENSE  licenses  NOTICE  site-docs
```

Check Kafka version:

```bash
/opt/kafka/bin/kafka-topics.sh --version
```

**Output:**
```
3.7.0
```
![Kafka version verification](./screens/version.png)

---

### 2. Start Zookeeper

Start Zookeeper service (required for Kafka):

```bash
/opt/kafka/bin/zookeeper-server-start.sh /opt/kafka/config/zookeeper.properties
```

![Zookeeper startup logs](./screens/zookeeper.png)

**Note:** Keep this terminal window open. Zookeeper must run continuously.

---

### 3. Start Kafka Server

Open a **new terminal** and start the Kafka broker:

```bash
/opt/kafka/bin/kafka-server-start.sh /opt/kafka/config/server.properties
```

![Kafka server startup logs](./screens/kafka%20logs.png)


**Note:** Keep this terminal window open. Kafka server must run continuously.

---

### 4. Verify Installation


#### Verify Zookeeper Port (2181)

```bash
netstat -tuln | grep 2181
```

**Output:**
```
tcp6       0      0 :::2181                 :::*                    LISTEN
```

![Zookeeper port listening](./screens/port%20zk.png)
**[Image: Screenshot of Zookeeper port listening]**

#### Verify Kafka Port (9092)

```bash
netstat -tuln | grep 9092
```

**Output:**
```
tcp6       0      0 :::9092                 :::*                    LISTEN
```

![Kafka port listening](./screens/port%20kafka.png)

#### Test Broker Connection

```bash
/opt/kafka/bin/kafka-broker-api-versions.sh --bootstrap-server localhost:9092 2>&1 | head -20
```

**Output:**
```
Vinus:9092 (id: 0 rack: null) -> (
        Produce(0): 0 to 10 [usable: 10],
        Fetch(1): 0 to 16 [usable: 16],
        ListOffsets(2): 0 to 8 [usable: 8],
        Metadata(3): 0 to 12 [usable: 12],
        ...
```

![Broker API versions output](./screens/broker%20connection.png)


**Kafka is now running successfully!**

---

### 5. Test with Console Producer and Consumer

#### Step 1: Create a Test Topic

```bash
/opt/kafka/bin/kafka-topics.sh --create \
  --topic test-topic \
  --bootstrap-server localhost:9092 \
  --partitions 3 \
  --replication-factor 1
```

**Output:**
```
Created topic test-topic.
```

![topic creation](./screens/topic.png)

#### Step 2: List Topics

```bash
/opt/kafka/bin/kafka-topics.sh --list --bootstrap-server localhost:9092
```

**Output:**
```
test-topic
```

#### Step 3: Describe Topic

```bash
/opt/kafka/bin/kafka-topics.sh --describe \
  --topic test-topic \
  --bootstrap-server localhost:9092
```

**Output:**
```
Topic: test-topic       TopicId: VIzIu6b9TSyr9U66KcA9UA PartitionCount: 3       ReplicationFactor: 1    Configs: 
        Topic: test-topic       Partition: 0    Leader: 0       Replicas: 0     Isr: 0
        Topic: test-topic       Partition: 1    Leader: 0       Replicas: 0     Isr: 0
        Topic: test-topic       Partition: 2    Leader: 0       Replicas: 0     Isr: 0
```

![topic description showing 3 partitions](./screens/topic%20list.png)


#### Step 4: Start Console Consumer

Open a **new terminal** and start the consumer:

```bash
/opt/kafka/bin/kafka-console-consumer.sh \
  --topic test-topic \
  --bootstrap-server localhost:9092 \
  --from-beginning
```


The consumer will wait for incoming messages.

#### Step 5: Start Console Producer

Open **another new terminal** and start the producer:

```bash
/opt/kafka/bin/kafka-console-producer.sh \
  --topic test-topic \
  --bootstrap-server localhost:9092
```

Type messages and press Enter after each:

```
> Hello TP!
> I'm soo tired
> I need some rest!!!!
```

![producer sending messages](./screens/prod.png)


#### Step 6: Verify Messages in Consumer

Check the consumer terminal - you should see the messages appear:

```
Hello Kafka!
This is a test message
Testing message flow
```

![received messages](./screens/cons.png)


Press `Ctrl+C` in both terminals to stop the producer and consumer.

---

## 2. Kafka with Docker

This part demonstrates running Kafka and Zookeeper using Docker containers.

---

### 1. Create Docker Compose File

Create `docker-compose.yml`:

```yaml
version: '3.8'

services:
  zookeeper:
    image: confluentinc/cp-zookeeper:7.5.0
    container_name: zookeeper
    environment:
      ZOOKEEPER_CLIENT_PORT: 2181
      ZOOKEEPER_TICK_TIME: 2000
    ports:
      - "2181:2181"

  kafka:
    image: confluentinc/cp-kafka:7.5.0
    container_name: kafka
    depends_on:
      - zookeeper
    ports:
      - "9092:9092"
    environment:
      KAFKA_BROKER_ID: 1
      KAFKA_ZOOKEEPER_CONNECT: zookeeper:2181
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://localhost:9092
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
      KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: 1
      KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: 1
```

---

### 2. Start Kafka Containers

Start both Zookeeper and Kafka containers:

```bash
docker-compose up -d
```

**Output:**
```
Creating network "kafka_default" with the default driver
Pulling zookeeper (confluentinc/cp-zookeeper:7.5.0)...
Creating zookeeper ... done
Creating kafka     ... done
```


![Docker containers starting](./screens/docker-up.png)

---

### 3. Verify Containers are Running

Check running containers:

```bash
docker ps
```

**Output:**
```
CONTAINER ID   IMAGE                             COMMAND                  CREATED         STATUS         PORTS
dc2e07f6b56f   confluentinc/cp-kafka:7.5.0       "/etc/confluent/dock…"   8 seconds ago   Up 8 seconds   0.0.0.0:9092->9092/tcp
202c4ea83808   confluentinc/cp-zookeeper:7.5.0   "/etc/confluent/dock…"   9 seconds ago   Up 8 seconds   0.0.0.0:2181->2181/tcp
```

![Docker containers running](./screens/docker-ps.png)

---

### 4. Test with Console Producer and Consumer

#### Step 1: Create a Test Topic

```bash
docker exec kafka kafka-topics --create \
  --topic docker-test-topic \
  --bootstrap-server localhost:9092 \
  --partitions 3 \
  --replication-factor 1
```

**Output:**
```
Created topic docker-test-topic.
```

![Topic creation in Docker](./screens/docker-topic-create.png)

#### Step 2: List Topics

```bash
docker exec kafka kafka-topics --list --bootstrap-server localhost:9092
```

**Output:**
```
docker-test-topic
```

![test topic](./screens/test-topic.png)

#### Step 3: Describe Topic

```bash
docker exec kafka kafka-topics --describe \
  --topic docker-test-topic \
  --bootstrap-server localhost:9092
```

**Output:**
```
Topic: docker-test-topic        TopicId: HG21xUbSQcSm1MtZ3wgYdw PartitionCount: 3       ReplicationFactor: 1
        Topic: docker-test-topic        Partition: 0    Leader: 1       Replicas: 1     Isr: 1
        Topic: docker-test-topic        Partition: 1    Leader: 1       Replicas: 1     Isr: 1
        Topic: docker-test-topic        Partition: 2    Leader: 1       Replicas: 1     Isr: 1
```



![Topic description in Docker](./screens/docker-topic-describe.png)

#### Step 4: Start Console Consumer

Open a **new terminal** and start the consumer:

```bash
docker exec -it kafka kafka-console-consumer \
  --topic docker-test-topic \
  --bootstrap-server localhost:9092 \
  --from-beginning
```


![Docker consumer waiting](./screens/docker-consumer.png)

The consumer will wait for incoming messages.

#### Step 5: Start Console Producer

Open **another terminal** and start the producer:

```bash
docker exec -it kafka kafka-console-producer \
  --topic docker-test-topic \
  --bootstrap-server localhost:9092
```

Type messages:

```
> Hello Docker!
> I'm done
> Uaghhhhhhhhhhhh
```

![Docker producer sending messages](./screens/docker-producer.png)

#### Step 6: Verify Messages in Consumer

Check the consumer terminal - messages should appear:

```
Hello from Docker!
Kafka in containers
Testing complete
```

![Docker consumer received messages](./screens/docker-consumer-msgs.png)

Press `Ctrl+C` in both terminals to stop producer and consumer.

---

### 5. Stop and Clean Up

Stop containers:

```bash
docker-compose down
```

**Output:**
```
Stopping kafka     ... done
Stopping zookeeper ... done
Removing kafka     ... done
Removing zookeeper ... done
Removing network kafka_default
```

![Docker cleanup](./screens/docker-down.png)

Remove volumes (optional - deletes all data):

```bash
docker-compose down -v
```

---

## 3. Spring Cloud Stream with Kafka

This part demonstrates building Kafka services using Spring Cloud Stream framework.

---

### Project Structure

```
kafka-streams-app/
├── pom.xml
└── src/main/java/com/kafka/streams/
    ├── KafkaStreamsApplication.java
    ├── controller/
    │   ├── ProducerController.java
    │   └── WebController.java
    ├── service/
    │   ├── ConsumerService.java
    │   ├── SupplierService.java
    │   ├── StreamProcessorService.java
    │   └── AnalyticsConsumerService.java
    └── model/
        ├── Message.java
        ├── Event.java
        └── Analytics.java
```



---

### 1. Dependencies (pom.xml)

Key dependencies used:

```xml
<dependencies>
    <dependency>
        <groupId>org.springframework.boot</groupId>
        <artifactId>spring-boot-starter-web</artifactId>
    </dependency>
    <dependency>
        <groupId>org.springframework.cloud</groupId>
        <artifactId>spring-cloud-stream</artifactId>
    </dependency>
    <dependency>
        <groupId>org.springframework.cloud</groupId>
        <artifactId>spring-cloud-stream-binder-kafka</artifactId>
    </dependency>
    <dependency>
        <groupId>org.springframework.cloud</groupId>
        <artifactId>spring-cloud-stream-binder-kafka-streams</artifactId>
    </dependency>
</dependencies>
```

---

### 2. Configuration (application.yml)

```yaml
spring:
  cloud:
    stream:
      kafka:
        binder:
          brokers: localhost:9092
      bindings:
        produceMessage-out-0:
          destination: messages
        consumeMessage-in-0:
          destination: messages
        supplyMessage-out-0:
          destination: events
        processStream-in-0:
          destination: events
        processStream-out-0:
          destination: analytics-results
```



---

### 3. Services Overview

#### A. Producer Service (REST Controller)

Sends messages to Kafka via REST API:

```java
@RestController
@RequestMapping("/api")
public class ProducerController {
    private final StreamBridge streamBridge;

    @PostMapping("/send")
    public String sendMessage(@RequestBody String content) {
        Message message = new Message(
            UUID.randomUUID().toString(),
            content,
            System.currentTimeMillis()
        );
        streamBridge.send("produceMessage-out-0", message);
        return "Message sent: " + message.getId();
    }
}
```

**Test:**
```bash
curl -X POST http://localhost:8080/api/send?content="Hello from REST"
```



---

#### B. Consumer Service

Consumes messages from Kafka topic:

```java
@Service
public class ConsumerService {
    @Bean
    public Consumer<Message> consumeMessage() {
        return message -> {
            System.out.println("CONSUMER: Received Message");
            System.out.println("Content: " + message.getContent());
        };
    }
}
```



---

#### C. Supplier Service

Automatically generates events every 2 seconds:

```java
@Service
public class SupplierService {
    @Bean
    public Supplier<Event> supplyMessage() {
        return () -> {
            Event event = new Event(
                UUID.randomUUID().toString(),
                types[random.nextInt(types.length)],
                random.nextDouble() * 100,
                System.currentTimeMillis()
            );
            return event;
        };
    }
}
```

Types: `CLICK`, `VIEW`, `PURCHASE`, `DOWNLOAD`



---

#### D. Stream Processing Service (Kafka Streams)

Real-time analytics with 10-second windows:

```java
@Service
public class StreamProcessorService {
    @Bean
    public Function<KStream<String, Event>, KStream<String, Analytics>> processStream() {
        return input -> input
            .groupBy((key, event) -> event.getType())
            .windowedBy(TimeWindows.ofSizeWithNoGrace(Duration.ofSeconds(10)))
            .aggregate(
                () -> new Analytics(null, 0, 0.0, 0.0, 0),
                (key, event, analytics) -> {
                    analytics.setCount(analytics.getCount() + 1);
                    analytics.setSum(analytics.getSum() + event.getValue());
                    analytics.setAverage(analytics.getSum() / analytics.getCount());
                    return analytics;
                }
            )
            .toStream()
            .map((windowedKey, analytics) -> new KeyValue<>(windowedKey.key(), analytics));
    }
}
```

Calculates: **Count**, **Sum**, **Average** per event type


---

#### E. Web Dashboard

Real-time analytics dashboard using Server-Sent Events (SSE):

**Controller:**
```java
@Controller
public class WebController {
    private final CopyOnWriteArrayList<SseEmitter> emitters = new CopyOnWriteArrayList<>();

    @GetMapping("/analytics/stream")
    public SseEmitter streamAnalytics() {
        SseEmitter emitter = new SseEmitter(Long.MAX_VALUE);
        emitters.add(emitter);
        return emitter;
    }
}
```

**Frontend:** HTML + JavaScript with SSE connection


---

### 4. Build and Run

Ensure Docker Kafka is running:

```bash
docker-compose up -d
```

Build the application:

```bash
cd kafka-streams-app
mvn clean package
```



Run the application:

```bash
java -jar target/kafka-streams-app-1.0.0.jar
```


---

### 5. Access the Application

**Web Dashboard:**
```
http://localhost:8080
```

**Send Message via REST:**
```bash
curl -X POST "http://localhost:8080/api/send?content=Test"
```

**Send Message via Web UI:**
- Open browser at `http://localhost:8080`
- Enter message in the input field
- Click "Send Message"

![alt text](image-1.png)

---

### 6. How It Works

1. **Supplier** generates random events (CLICK, VIEW, PURCHASE, DOWNLOAD) every 2 seconds → `events` topic
2. **Stream Processor** consumes from `events`, aggregates in 10-second windows, produces analytics → `analytics-results` topic
3. **Analytics Consumer** receives analytics and broadcasts via SSE to web clients
4. **Web Dashboard** displays real-time analytics with live updates
5. **Producer Controller** allows manual message sending via REST API → `messages` topic
6. **Message Consumer** logs received messages to console

**Data Flow:**
```
Supplier → events topic → Stream Processor → analytics-results topic → Web Dashboard
REST API → messages topic → Consumer (logs)
```



---

### 7. Console Output Examples

**Supplier generating events:**
```
📤 SUPPLIER: Generated Event - CLICK | Value: 45.32
📤 SUPPLIER: Generated Event - VIEW | Value: 78.91
📤 SUPPLIER: Generated Event - PURCHASE | Value: 23.45
```

**Stream processing:**
```
🔄 STREAM: Processing Event - CLICK
📊 ANALYTICS: CLICK | Count: 5 | Avg: 52.18
```

**Consumer receiving messages:**
```
📩 CONSUMER: Received Message
Content: Hello from REST
```

![alt text](image.png)

---

### 8. Features Summary

✅ **Producer Service** - REST API to send messages  
✅ **Consumer Service** - Consumes and logs messages  
✅ **Supplier Service** - Auto-generates events every 2 seconds  
✅ **Stream Processor** - Real-time analytics with windowing  
✅ **Web Dashboard** - Live visualization with SSE  

**Technologies:**
- Spring Boot 3.2.0
- Spring Cloud Stream 2023.0.0
- Kafka Streams
- Server-Sent Events (SSE)

---

**Date:** December 15, 2025  
**Kafka Version:** 3.7.0 (Part 1), 7.5.0 Docker Image (Part 2), Spring Cloud Stream (Part 3)  
**System:** Linux
