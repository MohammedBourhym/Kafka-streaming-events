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

**Date:** December 15, 2025  
**Kafka Version:** 3.7.0  
**System:** Linux
