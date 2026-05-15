# Architecture

```mermaid
flowchart TD
    subgraph Local Machine
        subgraph Kafka Ecosystem (Docker Containers)
            Z[Zookeeper] --- K[Kafka Broker]
            K --- SR[Schema Registry]
            
            K_TOPICS[(Topics: \n raw-transactions \n known-fraudsters \n fraud-alerts)]
        end
        
        subgraph Transaction Producer
            P_APP[Producer App]
        end
        
        subgraph Fraud Detector
            FD_APP[Kafka Streams Replica \n (Python Detector)]
            STATE[(Local State Store \n (In-Memory))]
            API[HTTP API Server]
        end
    end
    
    P_APP -- "Publishes Avro Events" --> K_TOPICS
    P_APP -- "Seeds Data (compacted)" --> K_TOPICS
    P_APP -- "Registers/Fetches Schemas" --> SR
    
    K_TOPICS -- "Consumes" --> FD_APP
    K_TOPICS -- "Loads as KTable" --> FD_APP
    
    FD_APP -- "Writes to & Reads from" --> STATE
    FD_APP -- "Publishes Alerts" --> K_TOPICS
    FD_APP -- "Registers/Fetches Schemas" --> SR
    
    API -- "Interactive Query" --> STATE
```

## Data Flow
1. **Transaction Producer**: Generates infinite stream of synthetic transaction events using Avro serialization. Pre-seeds a few known fraudsters into a compacted topic.
2. **Schema Registry**: Enforces schema evolution and compatibility for `TransactionEvent`.
3. **Kafka Broker**: Stores events across three topics (`raw-transactions`, `known-fraudsters`, `fraud-alerts`).
4. **Fraud Detector**: A Python replica of Kafka Streams logic. It maintains an in-memory dictionary for the `known-fraudsters` KTable. It statefully aggregates windowed transaction counts for the `raw-transactions` KStream using a tumbling window with a grace period.
5. **State Store & API**: The state is stored in an in-memory defaultdict, simulating RocksDB. A FastAPI server exposes this state to external queries.
