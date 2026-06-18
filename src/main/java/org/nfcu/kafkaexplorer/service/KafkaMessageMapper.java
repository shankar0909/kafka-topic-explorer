package org.nfcu.kafkaexplorer.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.nfcu.kafkaexplorer.dto.BrowserDtos.KafkaMessage;
import org.springframework.stereotype.Component;

@Component
public class KafkaMessageMapper {

    private final ObjectMapper objectMapper;

    public KafkaMessageMapper(ObjectMapper objectMapper) {
        this.objectMapper = objectMapper;
    }

    public KafkaMessage map(ConsumerRecord<String, Object> record) {
        return new KafkaMessage(
                record.topic(),
                record.partition(),
                record.offset(),
                record.timestamp(),
                record.key(),
                valueAsString(record.value()));
    }

    private String valueAsString(Object value) {
        if (value == null) {
            return "";
        }
        if (value instanceof CharSequence sequence) {
            return sequence.toString();
        }
        try {
            return objectMapper.writerWithDefaultPrettyPrinter().writeValueAsString(value);
        } catch (Exception ignored) {
            return String.valueOf(value);
        }
    }
}
