package com.example.kafka_producer.demo.config;

import io.camunda.client.CamundaClient;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.net.URI;
import java.time.Duration;

@Configuration
public class CamundaConfig {

    @Bean
    public CamundaClient camundaClient() {
        return CamundaClient.newClientBuilder()
                .restAddress(URI.create("http://localhost:8088"))
                .defaultRequestTimeout(Duration.ofSeconds(30))
                .build();
    }

}