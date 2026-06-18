package org.nfcu.kafkaexplorer.service;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicBoolean;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.nfcu.kafkaexplorer.dto.BrowserDtos.BrowseRequest;
import org.nfcu.kafkaexplorer.dto.BrowserDtos.KafkaMessage;
import org.nfcu.kafkaexplorer.dto.BrowserDtos.MessageResponse;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.stereotype.Service;
import org.springframework.util.StringUtils;

@Service
public class KafkaBrowserService {

    private static final int DEFAULT_MAX_MESSAGES = 100;
    private static final int MAX_ALLOWED_MESSAGES = 5_000;

    private final ConsumerFactory<String, Object> consumerFactory;
    private final KafkaMessageMapper mapper;
    private final ExecutorService liveExecutor = Executors.newSingleThreadExecutor();
    private final CopyOnWriteArrayList<KafkaMessage> liveMessages = new CopyOnWriteArrayList<>();
    private final AtomicBoolean liveRunning = new AtomicBoolean(false);

    private volatile Consumer<String, Object> liveConsumer;
    private volatile Future<?> liveTask;
    private volatile int liveMaxMessages = DEFAULT_MAX_MESSAGES;

    public KafkaBrowserService(ConsumerFactory<String, Object> browserConsumerFactory,
                               KafkaMessageMapper mapper) {
        this.consumerFactory = browserConsumerFactory;
        this.mapper = mapper;
    }

    public MessageResponse fetchExisting(BrowseRequest request) {
        String topic = requireTopic(request.topic());
        int maxMessages = sanitizeMaxMessages(request.maxMessages());
        List<KafkaMessage> messages = new ArrayList<>();

        try (Consumer<String, Object> consumer = consumerFactory.createConsumer(
                "kafka-message-explorer-fetch-" + UUID.randomUUID(), null)) {

            List<TopicPartition> partitions = topicPartitions(consumer, topic);
            consumer.assign(partitions);
            consumer.seekToBeginning(partitions);

            int emptyPolls = 0;
            while (messages.size() < maxMessages && emptyPolls < 3) {
                ConsumerRecords<String, Object> records = consumer.poll(Duration.ofMillis(600));
                if (records.isEmpty()) {
                    emptyPolls++;
                    continue;
                }
                emptyPolls = 0;
                records.forEach(record -> {
                    if (messages.size() < maxMessages) {
                        messages.add(mapper.map(record));
                    }
                });
            }
        }

        messages.sort(Comparator.comparing(KafkaMessage::timestamp,
                Comparator.nullsLast(Comparator.naturalOrder())).reversed());
        return new MessageResponse(messages.size(), false, messages);
    }

    public synchronized MessageResponse startLive(BrowseRequest request) {
        stopLive();
        String topic = requireTopic(request.topic());
        liveMaxMessages = sanitizeMaxMessages(request.maxMessages());
        liveMessages.clear();
        liveRunning.set(true);

        liveTask = liveExecutor.submit(() -> runLiveCapture(topic));
        return snapshot();
    }

    public synchronized MessageResponse stopLive() {
        liveRunning.set(false);
        Consumer<String, Object> consumer = liveConsumer;
        if (consumer != null) {
            consumer.wakeup();
        }
        Future<?> task = liveTask;
        if (task != null) {
            task.cancel(true);
        }
        return snapshot();
    }

    public MessageResponse snapshot() {
        return new MessageResponse(liveMessages.size(), liveRunning.get(), List.copyOf(liveMessages));
    }

    private void runLiveCapture(String topic) {
        try (Consumer<String, Object> consumer = consumerFactory.createConsumer(
                "kafka-message-explorer-live-" + UUID.randomUUID(), null)) {

            liveConsumer = consumer;
            List<TopicPartition> partitions = topicPartitions(consumer, topic);
            consumer.assign(partitions);
            consumer.seekToEnd(partitions);

            while (liveRunning.get() && liveMessages.size() < liveMaxMessages) {
                ConsumerRecords<String, Object> records = consumer.poll(Duration.ofMillis(750));
                records.forEach(record -> liveMessages.add(0, mapper.map(record)));
            }
        } catch (Exception ignored) {
            // Wakeup during stop is expected. The UI retrieves the current snapshot.
        } finally {
            liveRunning.set(false);
            liveConsumer = null;
        }
    }

    private List<TopicPartition> topicPartitions(Consumer<String, Object> consumer, String topic) {
        List<PartitionInfo> infos = consumer.partitionsFor(topic);
        if (infos == null || infos.isEmpty()) {
            throw new IllegalArgumentException("Topic not found or no partition metadata available: " + topic);
        }
        return infos.stream()
                .map(info -> new TopicPartition(info.topic(), info.partition()))
                .toList();
    }

    private String requireTopic(String topic) {
        if (!StringUtils.hasText(topic)) {
            throw new IllegalArgumentException("Topic is required.");
        }
        return topic.trim();
    }

    private int sanitizeMaxMessages(Integer requested) {
        int value = requested == null ? DEFAULT_MAX_MESSAGES : requested;
        if (value < 1) {
            throw new IllegalArgumentException("Max Messages must be greater than zero.");
        }
        return Math.min(value, MAX_ALLOWED_MESSAGES);
    }
}
