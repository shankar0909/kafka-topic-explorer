package org.nfcu.kafkaexplorer.controller;

import org.nfcu.kafkaexplorer.dto.BrowserDtos.PublishRequest;
import org.nfcu.kafkaexplorer.dto.BrowserDtos.PublishResponse;
import org.nfcu.kafkaexplorer.service.KafkaPublishService;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;

@RestController
public class PublishController {

    private final KafkaPublishService publishService;

    public PublishController(KafkaPublishService publishService) {
        this.publishService = publishService;
    }

    @PostMapping({"/api/publisher/send", "/kafka-topic-browser/api/publisher/send"})
    public PublishResponse publish(@RequestBody PublishRequest request) throws Exception {
        return publishService.publish(request);
    }
}
