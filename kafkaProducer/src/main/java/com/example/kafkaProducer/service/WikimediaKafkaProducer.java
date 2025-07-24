package com.example.kafkaProducer.service;

import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import reactor.core.Disposable;

@Service
public class WikimediaKafkaProducer {

    private static Logger logger = LoggerFactory.getLogger(WikimediaKafkaProducer.class);
    private final KafkaProducerService producerService;
    private final WikimediaEventService eventService;

    private Disposable subscription;

    public WikimediaKafkaProducer(KafkaProducerService producerService, WikimediaEventService eventService) {
        this.producerService = producerService;
        this.eventService = eventService;
    }

    @PostConstruct
    public void startProducing() {
        subscription = eventService.getRecentChangeStream()
                .subscribe(event -> {
                  producerService.sendMessage("wikimedia-recent-changes", event);
                }, error -> {
                logger.error("Error in event stream: {}", error.getMessage());
        });
    }

    @PreDestroy
    public void shutdown() {
        if (subscription != null && !subscription.isDisposed()) {
            subscription.dispose();
        }
    }
}
