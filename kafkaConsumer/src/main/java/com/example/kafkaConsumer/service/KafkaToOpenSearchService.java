package com.example.kafkaConsumer.service;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.annotation.PostConstruct;
import lombok.extern.slf4j.Slf4j;
import org.opensearch.action.index.IndexRequest;
import org.opensearch.action.index.IndexResponse;
import org.opensearch.client.RequestOptions;
import org.opensearch.client.RestHighLevelClient;
import org.opensearch.client.indices.CreateIndexRequest;
import org.opensearch.client.indices.GetIndexRequest;
import org.opensearch.common.xcontent.XContentType;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.util.Map;

@Slf4j
@Service
public class KafkaToOpenSearchService {

    private final RestHighLevelClient openSearchClient;
    private final ObjectMapper objectMapper;

    public KafkaToOpenSearchService(RestHighLevelClient openSearchClient, ObjectMapper objectMapper) {
        this.openSearchClient = openSearchClient;
        this.objectMapper = objectMapper;
    }

    @KafkaListener(topics="wikimedia-recent-changes", groupId = "openSearch-consumer-group")
    public void consume(String message) {
        if (!indexExists("wikimedia")) {
            this.createIndex("wikimedia");
        }

        log.info("Received '{}'", message);

        try {
            Map<String, Object> dataMap = objectMapper.readValue(message, new TypeReference<Map<String, Object>>() {
            });

            IndexRequest request = new IndexRequest("wikimedia").source(dataMap, XContentType.JSON);

            IndexResponse response = openSearchClient.index(request, RequestOptions.DEFAULT);
            log.info("Indexed with ID: '{}'", response.getId());
        } catch (Exception e) {
            log.error("Error occurred while consuming message '{}'", message, e);
        }
    }

    @PostConstruct
    private void createIndex() {
        if (!indexExists("wikimedia")) {
            this.createIndex("wikimedia");
        }
    }

    private boolean indexExists(String indexName) throws RuntimeException {
        boolean indexExists = false;

        try {
            indexExists = openSearchClient.indices().exists(new GetIndexRequest(indexName), RequestOptions.DEFAULT);
        } catch (IOException e) {
            log.error("Error occurred while checking if index: '{}' exists", "wikimedia", e);
            throw new RuntimeException("Index existence failed for: " + indexName, e);
        }

        return indexExists;
    }

    private void createIndex(String indexName) throws RuntimeException {
        CreateIndexRequest createIndexRequest = new CreateIndexRequest(indexName);
        try {
            openSearchClient.indices().create(createIndexRequest, RequestOptions.DEFAULT);
            log.info("The '{}' index was created", indexName);
        } catch (IOException e) {
            log.error("Error occurred while creating new index named: '{}'", indexName, e);
            throw new RuntimeException("Error occurred while creating index: '{}'" + indexName, e);
        }
    }
}
