package org.nfcu.kafkaexplorer.controller;

import org.nfcu.kafkaexplorer.dto.BrowserDtos.BrowseRequest;
import org.nfcu.kafkaexplorer.dto.BrowserDtos.MessageResponse;
import org.nfcu.kafkaexplorer.service.KafkaBrowserService;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;

@RestController
public class BrowserController {

    private final KafkaBrowserService browserService;

    public BrowserController(KafkaBrowserService browserService) {
        this.browserService = browserService;
    }

    @PostMapping({"/api/browser/fetch", "/kafka-topic-browser/api/browser/fetch"})
    public MessageResponse fetchExisting(@RequestBody BrowseRequest request) {
        return browserService.fetchExisting(request);
    }

    @PostMapping({"/api/browser/live/start", "/kafka-topic-browser/api/browser/live/start"})
    public MessageResponse startLive(@RequestBody BrowseRequest request) {
        return browserService.startLive(request);
    }

    @PostMapping({"/api/browser/live/stop", "/kafka-topic-browser/api/browser/live/stop"})
    public MessageResponse stopLive() {
        return browserService.stopLive();
    }

    @GetMapping({"/api/browser/live/messages", "/kafka-topic-browser/api/browser/live/messages"})
    public MessageResponse liveMessages() {
        return browserService.snapshot();
    }
}
