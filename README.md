# distributed-log-pipeline

A distributed pipeline for moving high volumes of log and event records across services.
Early scaffold.

Producers write records, a partitioned Kafka log carries them, and C++ consumer services
process, transform, and forward them. Ordering, replication, and delivery semantics are
handled deliberately rather than left to the client defaults.

```
cmake -B build && cmake --build build
./build/producer/producer --brokers localhost:9092 --topic records
./build/consumer/consumer --brokers localhost:9092 --group pipeline
```

C++17, Apache Kafka (librdkafka), Kubernetes, Linux.
