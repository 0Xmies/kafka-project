package com.example.kafkaConsumer.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.annotation.PostConstruct;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.opensearch.action.bulk.BulkRequest;
import org.opensearch.action.bulk.BulkResponse;
import org.opensearch.action.index.IndexRequest;
import org.opensearch.action.index.IndexResponse;
import org.opensearch.client.RequestOptions;
import org.opensearch.client.RestHighLevelClient;
import org.opensearch.client.indices.CreateIndexRequest;
import org.opensearch.client.indices.GetIndexRequest;
import org.opensearch.common.xcontent.XContentType;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.util.HashMap;
import java.util.List;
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

//    @KafkaListener(topics="wikimedia-recent-changes", groupId = "openSearch-consumer-group")
//    public void consume(ConsumerRecord<String, String> record, Acknowledgment ack) {
//        if (!indexExists("wikimedia")) {
//            this.createIndex("wikimedia");
//        }
//
//        log.info("Received '{}'", record.value());
//
//        BulkRequest bulkRequest = new BulkRequest();
//
//        // either make or use unique id
//        // String id = record.topic() + "_" + record.partition() + "_" + record.offset();
//        String id = getIdFromMessage(record.value());
//
//
//        try {
//            Map<String, Object> dataMap = objectMapper.readValue(record.value(), new TypeReference<>() {
//            });
//
//            IndexRequest request = new IndexRequest("wikimedia")
//                    .source(dataMap, XContentType.JSON)
//                    .id(id);
//
//            IndexResponse response = openSearchClient.index(request, RequestOptions.DEFAULT);
//            log.info("Indexed with ID: '{}'", response.getId());
//            ack.acknowledge();
//        } catch (Exception e) {
//            log.error("Error occurred while consuming message '{}'", record.value(), e);
//        }
//    }

    @KafkaListener(topics="wikimedia-recent-changes", groupId = "openSearch-consumer-group")
    public void consumeBatch(List<ConsumerRecord<String, String>> records, Acknowledgment ack) {
        if (!indexExists("wikimedia")) {
            this.createIndex("wikimedia");
        }
        log.info("Received Batch with size: '{}'", records.size());

        BulkRequest bulkRequest = new BulkRequest();

        for (ConsumerRecord<String, String> record : records) {
            try {
                Map<String, Object> dataMap = objectMapper.readValue(record.value(), new TypeReference<>() {
                });

                String id = getIdFromMessage(record.value());
                IndexRequest request = new IndexRequest("wikimedia")
                        .source(dataMap, XContentType.JSON)
                        .id(id);

                bulkRequest.add(request);
            } catch (Exception e) {
                log.error("Error occurred while consuming message '{}'", record.value(), e);
            }
        }

        try {
            if (bulkRequest.numberOfActions() > 0) {
                BulkResponse bulkResponse = openSearchClient.bulk(bulkRequest, RequestOptions.DEFAULT);
                if (bulkResponse.hasFailures()) {
                    log.error("Bulk indexing had failures: '{}'" , bulkResponse.buildFailureMessage());
                } else {
                    ack.acknowledge();
                }
            }
        } catch (Exception e) {
            log.error("Exception during bulk processing.", e);
        }
    }

    private String getIdFromMessage(String json) throws RuntimeException {
        String id;

        try {
            id = objectMapper.readTree(json).get("meta").get("id").toPrettyString();
        } catch (JsonProcessingException e) {
            log.error("Error occurred while parsing json", e);
            throw new RuntimeException(e);
        }

        return id;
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

        Map<String, Object> logParamsMapping = new HashMap<>();
        logParamsMapping.put("type", "object");
        logParamsMapping.put("enabled", false);

        Map<String, Object> properties = new HashMap<>();
        properties.put("log_params", logParamsMapping);

        Map<String, Object> mapping = new HashMap<>();
        mapping.put("properties", properties);

        createIndexRequest.mapping(mapping);
        try {
            openSearchClient.indices().create(createIndexRequest, RequestOptions.DEFAULT);
            log.info("The '{}' index was created", indexName);
        } catch (IOException e) {
            log.error("Error occurred while creating new index named: '{}'", indexName, e);
            throw new RuntimeException("Error occurred while creating index: '{}'" + indexName, e);
        }
    }
}
