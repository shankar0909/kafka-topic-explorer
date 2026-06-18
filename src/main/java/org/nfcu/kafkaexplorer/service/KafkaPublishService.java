package org.nfcu.kafkaexplorer.service;

import java.util.UUID;
import java.util.concurrent.TimeUnit;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.commons.lang3.StringUtils;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.nfcu.kafkaexplorer.dto.BrowserDtos.PublishRequest;
import org.nfcu.kafkaexplorer.dto.BrowserDtos.PublishResponse;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

@Service
public class KafkaPublishService {

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper;

    public KafkaPublishService(KafkaTemplate<String, String> browserKafkaTemplate,
                               ObjectMapper objectMapper) {
        this.kafkaTemplate = browserKafkaTemplate;
        this.objectMapper = objectMapper;
    }

    public PublishResponse publish(PublishRequest request) throws Exception {
        if (!StringUtils.isNotBlank(request.topic())) {
            throw new IllegalArgumentException("Topic is required.");
        }
        if (!StringUtils.isNotBlank(request.payload())) {
            throw new IllegalArgumentException("Payload is required.");
        }

        // Validate JSON while publishing the exact original payload string.
        objectMapper.readTree(request.payload());

        String key =  request.key() != null ? request.key() : UUID.randomUUID().toString();

        SendResult<String, String> result = kafkaTemplate
                .send(request.topic().trim(), StringUtils.trimToNull(key), request.payload())
                .get(15, TimeUnit.SECONDS);

        RecordMetadata metadata = result.getRecordMetadata();
        return new PublishResponse("SUCCESS", metadata.topic(), metadata.partition(), metadata.offset(), metadata.timestamp());
    }
}
