# Development setup

## Docker compose
To bootstrap all required dependencies, execute in the repository root:
```bash
docker compose up
```

## Services
* Zookeeper (port 2181)
* Kafka (port 9092)
* S3Mock (host port 19090)
* Grafana (port 3000) 
    * http://localhost:3000/explore

## Troubleshooting

Interactive kafka message producer:
```bash
docker exec -it dep_kafka kafka-console-producer.sh --bootstrap-server kafka:9092 --topic test-topic
```
