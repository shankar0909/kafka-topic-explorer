package org.nfcu.kafkaexplorer.dto;

import java.util.List;

public final class BrowserDtos {
    private BrowserDtos() {}

    public record BrowseRequest(String topic, Integer maxMessages) {}

    public record KafkaMessage(
            String topic,
            int partition,
            long offset,
            Long timestamp,
            String key,
            String value) {}

    public record MessageResponse(
            int count,
            boolean running,
            List<KafkaMessage> messages) {}

    public record PublishRequest(
            String topic,
            String key,
            String payload) {}

    public record PublishResponse(
            String status,
            String topic,
            int partition,
            long offset,
            long timestamp) {}

    public record ErrorResponse(String message) {}
}
