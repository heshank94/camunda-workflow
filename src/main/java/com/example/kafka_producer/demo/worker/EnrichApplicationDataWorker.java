package com.example.kafka_producer.demo.worker;

import io.camunda.client.api.response.ActivatedJob;
import io.camunda.client.api.worker.JobClient;
import io.camunda.client.api.worker.JobHandler;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.util.Map;

@Component
public class EnrichApplicationDataWorker implements JobHandler {
    private static final Logger log = LoggerFactory.getLogger(EnrichApplicationDataWorker.class);

    @Override
    public void handle(JobClient client, ActivatedJob job) throws Exception {
        Map<String, Object> vars = job.getVariablesAsMap();

        Integer income = (Integer) vars.get("income");
        Integer creditScore = (Integer) vars.get("creditScore");
        Integer requestAmount = (Integer) vars.get("requestAmount");
        log.info("EnrichApplicationDataWorker - Received Job: income={}, creditScore={}, requestAmount={}", income, creditScore, requestAmount);

        client
                .newCompleteCommand(job.getKey())
                .variables(Map.of(
                        "applicationStatus", "DATA_ENRICHED"
                ))
                .send()
                .join();

        log.info("EnrichApplicationDataWorker - Job completed successfully");
    }
}
