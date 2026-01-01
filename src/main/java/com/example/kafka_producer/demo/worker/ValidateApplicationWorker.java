package com.example.kafka_producer.demo.worker;

import io.camunda.client.api.response.ActivatedJob;
import io.camunda.client.api.worker.JobClient;
import io.camunda.client.api.worker.JobHandler;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.util.Map;

@Component
public class ValidateApplicationWorker implements JobHandler {
    private static final Logger log = LoggerFactory.getLogger(ValidateApplicationWorker.class);

    @Override
    public void handle(JobClient client, ActivatedJob job) throws Exception {
        Map<String, Object> vars = job.getVariablesAsMap();

        Integer requestedAmount = (Integer) vars.get("requestedAmount");
        log.info("ValidateApplicationWorker - Received Job: requestedAmount={}", requestedAmount);

        if (requestedAmount == null || requestedAmount < 1_000) {
            client
                    .newThrowErrorCommand(job.getKey())
                    .errorCode("INVALID_APPLICATION")
                    .errorMessage("Requested amount exceeds allowed limit")
                    .variables(Map.of(
                            "applicationStatus", "VALIDATION_FAILED"
                    ))
                    .send()
                    .join();

            log.info("ValidateApplicationWorker INVALID_APPLICATION error triggered");
            return;
        }

        client
                .newCompleteCommand(job.getKey())
                .variables(Map.of(
                        "applicationStatus", "VALIDATED"
                ))
                .send()
                .join();

        log.info("ValidateApplicationWorker - Job completed successfully");
    }
}
