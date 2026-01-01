package com.example.kafka_producer.demo.worker;

import io.camunda.client.api.response.ActivatedJob;
import io.camunda.client.api.worker.JobClient;
import io.camunda.client.api.worker.JobHandler;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.util.Map;

@Component
public class FraudCheckWorker implements JobHandler {
    private static final Logger log = LoggerFactory.getLogger(FraudCheckWorker.class);

    @Override
    public void handle(JobClient client, ActivatedJob job) throws Exception {
        Map<String, Object> vars = job.getVariablesAsMap();
        Integer income = (Integer) vars.get("income");
        Integer creditScore = (Integer) vars.get("creditScore");
        log.info("FraudCheckWorker - Received Job: income={}, creditScore={}", income, creditScore);

        boolean fraudSuspected = income < 1000 && creditScore < 50;
        client
                .newCompleteCommand(job.getKey())
                .variables(Map.of(
                        "applicationStatus", "FRAUD_CHECKED",
                        "fraudSuspected", fraudSuspected
                ))
                .send()
                .join();

        log.info("FraudCheckWorker - Job completed successfully");
    }
}
