<center><h1> Queues for Kafka introduction </h1></center>

[Detailed Overview](https://cwiki.apache.org/confluence/display/KAFKA/KIP-932%3A+Queues+for+Kafka#KIP932:QueuesforKafka-ProposedChanges) (focus on Proposed changes section)

## General

- There are no changes when it comes to **Producers** and **Topics**.
- New type of consumers is introduced, **Share Consumers**, that are grouped into **Share Groups**.
- The producer is unaware whether the data is consumed by standard or Share Consumers.
- The same topic can be consumed by both standard and Share Consumers.
- Consumer Groups and Share Groups are in the same namespace.

## Consumer Types Comparison

| | <h4> Standard Consumers </h4> | <h4> Share Consumers </h4> |
| :----------- | :-----------: | :-----------: |
| <h5> Approach </h5> | **Streaming** <br> Partition-centric. Ensures strict ordering and replayability. | **Queueing** <br> Record-centric. Optimized for load-balancing and cooperative consumption. |
| <h5> Scalability </h5> | **Static Coupling** <br> Number of active consumers is limited by the number of partitions (max 1 consumer per partition). | **Dynamic Decoupling** <br> Number of consumers can exceed the number of partitions. Individual records are load-balanced across all available members. |
| <h5> Ordering </h5> | **Strict** ordering within a partition. | **Not guaranteed.** Records may be processed out of order due to parallel processing and redelivery. |
| <h5> Rebalancing </h5> | **Heavyweight** <br> Partition ownership is revoked and reassigned. <br> Often requires synchronization barriers. | **Lightweight** <br> The broker simply assigns the next available record to any available consumer. <br> No fencing or stopping is required. |

## Record State & Persistance
| | <h4> Standard Consumers </h4> | <h4> Share Consumers </h4> |
| :----------- | :-----------: | :-----------: |
| <h5> State <br> Management </h5> | **Client-side Offsets** <br> Tracks a linear "high-water mark" offset per partition. <br> Consumers own a partition indefinitely until rebalance. | **Broker-side Record State** <br> Tracks "in-flight" records within a sliding window. <br> Records are Acquired (locked) by a consumer for a specific duration (default 30s). |
| <h5> Consumption <br> State Structure </h5> | Single numerical offset per partition per consumer group. <br> Indicates the position where the consumer will read next. <br> It assumes all records prior to this offset are processed. | Sliding window with state of individual records within it. <br> Maintained per partition per share group. <br> The states of records are: **Available, Acquired, Acknowledged or Archived.** <br> It assumes that all states behind the sliding window are Archived, <br> while all states in front of it are Available. [See for more detail](https://cwiki.apache.org/confluence/display/KAFKA/KIP-932:+Queues+for+Kafka#KIP932:QueuesforKafka-Recorddeliveryandacknowledgement)|
| <h5> Persistance </h5> | Offsets stored in `__consumer_offsets`. | Record State stored in `__share_group_state`. |

## Client API
| | <h4> Standard Consumers </h4> | <h4> Share Consumers </h4> |
| :----------- | :-----------: | :-----------: |
| <h5> Implicit State <br> Management </h5> | **Auto-Commit** <br> The client automatically sends commit request <br> for the offset of last record after some time (default 5s). | **Implicit Acknowledgement** <br> The next call for `poll()` automatically confirms to the broker <br> that all records from previous batch were successfully processed. |
| <h5> Explicit State <br> Management </h5> | The client application calls `commitSync()` or `commitAsync()`. | The client application calls `acknowledge(record, AcknowledgeType.X)` <br> to mark status, and `commitSync()` or `commitAsync()` to send it to broker. <br> It allows granular control per record. Calling `poll()` without acknowledging <br> previous records in explicit mode throws an `IllegalStateException`. |
| <h5> Assignment <br> Methods </h5> | **Flexible** <br> Supports dynamic `subscribe()` or <br> manual `assign()` to specific partitions. | **Subscribe Only** <br> Must use `subscribe()`. Manual `assign()` is **not** supported <br> as the broker manages distribution. |

## Error Handling & Isolation
| | <h4> Standard Consumers </h4> | <h4> Share Consumers </h4> |
| :----------- | :-----------: | :-----------: |
| <h5> Unprocessable <br> Record State </h5> | **Blocking** <br> Consumption of the partition is blocked unless <br> the application manually catches the error and commits past it. | **Archived (Dead Letter)** <br> Bad records can be REJECTED or automatically archived <br> after exceeding the `delivery.count.limit`. |
| <h5> Offset Reset <br> Behavior </h5> | Configured **Client-Side** via `auto.offset.reset` ("earliest" or "latest"). | Configured **Broker-Side** via Group Configuration `share.auto.offset.reset`. <br> This ensures consistent behavior for the whole group. |
| <h5> Isolation Level </h5> | Configured **Client-Side** via `isolation.level` per consumer. | Configured **Broker-Side** via Group Configuration `share.isolation.level`. <br> Applies to the entire share group. |

## Running Kafka Clients Examples

**DISCLAIMER:** These classes are for LOCAL TESTING only. They assume a Kafka broker is running at localhost:9092.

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
