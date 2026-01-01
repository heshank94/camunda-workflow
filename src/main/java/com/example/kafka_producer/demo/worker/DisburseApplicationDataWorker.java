package com.example.kafka_producer.demo.worker;

import io.camunda.client.api.response.ActivatedJob;
import io.camunda.client.api.worker.JobClient;
import io.camunda.client.api.worker.JobHandler;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.Map;

@Component
public class DisburseApplicationDataWorker implements JobHandler {
    private static final Logger log = LoggerFactory.getLogger(DisburseApplicationDataWorker.class);

    @Override
    public void handle(JobClient client, ActivatedJob job) throws Exception {
        Map<String, Object> vars = job.getVariablesAsMap();

        Integer income = (Integer) vars.get("income");
        Integer creditScore = (Integer) vars.get("creditScore");
        log.info("DisburseApplicationWorker - Disbursing income={}, creditScore={}", income, creditScore);

        boolean success = income > 1000 && creditScore > 50;
        if (!success) {
            log.error("DisburseApplicationWorker - Disbursement FAILED");

            client.newThrowErrorCommand(job.getKey())
                    .errorCode("DISBURSEMENT_FAILED")
                    .errorMessage("Payment gateway failure")
                    .send()
                    .join();
            return;
        }

        client
                .newCompleteCommand(job.getKey())
                .variables(Map.of(
                        "applicationStatus", "DISBURSED_APPLICATION",
                        "disbursedAt", Instant.now().toString()
                ))
                .send()
                .join();

        log.info("DisburseApplicationDataWorker - Job completed successfully");
    }
}
