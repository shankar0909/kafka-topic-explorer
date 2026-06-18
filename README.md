# Kafka Message Explorer

A single-JAR Spring Boot utility for Kafka event validation.

## Capabilities

- Fetch existing messages from a topic with a size limit.
- Live capture messages published after capture starts.
- Publish a JSON test message to a topic.
- Profile-based Kafka and Schema Registry configuration.
- Thymeleaf UI and REST APIs in the same Spring Boot app.
- AKS-friendly routing: UI/API also available under `/kafka-topic-browser` without using `server.servlet.context-path`.
- Actuator remains available at `/actuator/...` for standard liveness/readiness probes.

## Run locally

```bash
mvn clean package
java -jar target/kafka-message-explorer-20.0.0.jar --spring.profiles.active=local
```

Open:

```text
http://localhost:8080/kafka-topic-browser
```

## AKS notes

Do not set `server.servlet.context-path` unless your Helm probes are updated accordingly.

This app explicitly maps:

```text
/kafka-topic-browser
/kafka-topic-browser/css/app.css
/kafka-topic-browser/js/app.js
/kafka-topic-browser/api/browser/...
/kafka-topic-browser/api/publisher/...
```

Actuator remains:

```text
/actuator/health/liveness
/actuator/health/readiness
```

## Important producer note

The Publish Message tab publishes JSON as a String message using `StringSerializer`.
It is intended for test messages. If your target topic strictly requires Confluent Avro wire format, add an Avro producer implementation instead of using this JSON string producer.
