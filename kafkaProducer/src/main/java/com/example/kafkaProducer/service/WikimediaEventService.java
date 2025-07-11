package com.example.kafkaProducer.service;

import org.springframework.stereotype.Service;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.publisher.Flux;

@Service
public class WikimediaEventService {

    private final WebClient webClient;

    public WikimediaEventService() {
        this.webClient = WebClient.create("https://stream.wikimedia.org/v2/stream/recentchange");
    }

    public Flux<String> getRecentChangeStream() {
        return webClient.get()
                .retrieve()
                .bodyToFlux(String.class);
    }
}
