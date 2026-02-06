<center><h1> Queues for Kafka introduction </h1></center>

[Brief Queues For Kafka Introduction](https://syntio.atlassian.net/wiki/spaces/SL/pages/3380838401/Kafka+4.2+-+Share+Groups+Queues+for+Kafka)

[Detailed Overview](https://cwiki.apache.org/confluence/display/KAFKA/KIP-932%3A+Queues+for+Kafka#KIP932:QueuesforKafka-ProposedChanges) (focus on Proposed changes section)

[KafkaShareConsumer Java Client Doc](https://kafka.apache.org/40/javadoc/org/apache/kafka/clients/consumer/KafkaShareConsumer.html)

## Running Kafka Clients Examples

**DISCLAIMER:** These classes are for LOCAL TESTING only. They assume a Kafka broker is running at localhost:9092.

### 0. PREREQUISITES
Ensure you have the following installed on your local machine:

* **Java Development Kit (JDK) 22+**
* **Apache Maven (3.9+)**
* **Docker & Docker Compose** (or alternative): 
    * Required to run the local Kafka broker environment.
    * [Setup Kafka with Queues enabled](https://developer.confluent.io/confluent-tutorials/queues-for-kafka/#:~:text=Docker-,instructions,-Prerequisites) (focus on Docker instructions dropdown at the bottom of the page)  

### 1. PREPARE THE PROJECT
Run this command to compile and copy dependencies:
```mvn clean package -DskipTests && mvn dependency:copy-dependencies -DoutputDirectory=target/lib```

### 2. CLI ARGUMENTS (Key-Value Style)
All clients support the following flags:
--server `<address>` (**Default:** localhost:9092, **Max.** 255 chars)
--topic `<name>` (Repeatable for Consumers, **Default:** foo, **Max.** 255 chars)
--group `<id>` (Consumers only, **Default:** test, **Max.** 255 chars)
--sleep `<ms>` (**Default:** 1000, **Min** 1, , **Max.** 10000)

### 3. RUNNING EXAMPLES
**Note:** Use ";" instead of ":" for Classpath on Windows.

- **PRODUCER:** `java -cp "target/classes:target/lib/*" com.kafka.examples.basic.BasicProducer --topic foo`

- **CONSUMER (Single Topic):** `java -cp "target/classes:target/lib/*" com.kafka.examples.basic.BasicStandardConsumer --topic foo`

- **CONSUMER (Multiple Topics):** `java -cp "target/classes:target/lib/*" com.kafka.examples.basic.BasicStandardConsumer --topic foo --topic bar --topic news`

- **EXPLICIT CONSUMERS:** `java -cp "target/classes:target/lib/*" com.kafka.examples.explicit.ExplicitStandardConsumer --group my-group`

### 4. GRACEFUL STOP
Use Ctrl+C to trigger the shutdown hook for safe connection closing.
