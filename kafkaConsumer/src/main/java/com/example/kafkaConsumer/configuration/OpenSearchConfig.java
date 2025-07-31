package com.example.kafkaConsumer.configuration;

import org.apache.http.HttpHost;
import org.opensearch.client.RestClient;
import org.opensearch.client.RestClientBuilder;
import org.opensearch.client.RestHighLevelClient;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class OpenSearchConfig {

    @Bean
    public RestHighLevelClient openSearchClient() {

        RestClientBuilder builder = RestClient.builder(
                new HttpHost("172.26.2.109", 9200, "http"));

        return new RestHighLevelClient(builder);
    }
}
