# Decisions

## 1. Why Python was used instead of official Java Kafka Streams
The official Kafka Streams library is tightly coupled with Java/Scala ecosystem. While Faust is a popular Python stream processing library, it does not fully replicate the Kafka Streams DSL, RocksDB local state binding, and Interactive Queries seamlessly out-of-the-box. 
Per the project constraint ("implement a Python-based Kafka stream-processing equivalent using Kafka consumers/producers and local state management"), we built a custom replica in Python. It handles consuming the stream, maintaining an in-memory "KTable" for reference data, maintaining windowed state in a native Python dictionary (in lieu of RocksDB), and exposing Interactive Queries via a FastAPI HTTP layer.

**Limitations**: 
- Missing RocksDB persistence (state is lost on restart).
- Lacks automatic partition assignment scaling (this replica is single-node).
- Missing Kafka Streams's built-in Exactly-Once Semantics `exactly_once_v2`. 

## 2. Exactly-Once Semantics (EOS) Analysis

### What EOS guarantees
In a standard Java Kafka Streams application, enabling `processing.guarantee=exactly_once_v2` ensures that a full process iteration—consuming an offset from the input topic, updating the internal state store (backed by RocksDB and a changelog topic), and producing an output message to the destination topic—occurs as a single, atomic transaction. If any part fails, the entire transaction is rolled back, preventing duplicate alerts or skewed state aggregations.

### Java Kafka Streams Configuration Snippet
```java
Properties props = new Properties();
props.put(StreamsConfig.APPLICATION_ID_CONFIG, "fraud-detector-app");
props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
// Enable exactly-once semantics
props.put(StreamsConfig.PROCESSING_GUARANTEE_CONFIG, StreamsConfig.EXACTLY_ONCE_V2);

// Windowing config snippet
TimeWindows tumblingWindow = TimeWindows.ofSizeWithNoGrace(Duration.ofMinutes(10))
    .grace(Duration.ofMinutes(2)); // 2-minute grace period
```

### Performance trade-offs of EOS
EOS introduces overhead due to the two-phase commit protocol. This involves coordinator communication, transaction markers written to the log, and fsyncs.
- **Higher Latency**: The system must wait for the transaction to complete across the producer, consumer, and state changelogs before data is visible to `read_committed` downstream consumers.
- **Lower Throughput**: Due to increased overhead and synchronous coordination.
- **Broker Load**: Higher CPU and disk I/O on brokers handling transaction logs.

### When At-Least-Once is acceptable
At-least-once processing (which guarantees no data loss but allows duplicates) is acceptable in scenarios where idempotency can be handled downstream, or where slight inaccuracies are tolerable in exchange for maximum throughput. For example, a real-time metrics dashboard tracking total site visits per minute can tolerate a minor overcount (duplicate) much better than a banking ledger processing wire transfers.

## 3. Late-Arriving Event Handling

### Grace Period Explanation
Network partitions or offline devices can cause events to arrive out of order. A 10-minute tumbling window might logically end at 10:10, but an event that actually occurred at 10:09 might not arrive at the stream processor until 10:11. 
A **grace period** (configured to 2 minutes) keeps the 10:00-10:10 window open for late arrivals until the processor's stream time reaches 10:12.

### What happens after the grace period expires
If an event arrives with an event time of 10:09, but the stream time has already advanced past 10:12 (the end of the grace period), the event is dropped. It will not be processed, and it will not update the state store or trigger an alert. In this Python replica, late events are logged as warnings and gracefully skipped.
