package com.example.kafka_producer.demo.worker;

import io.camunda.client.api.response.ActivatedJob;
import io.camunda.client.api.worker.JobClient;
import io.camunda.client.api.worker.JobHandler;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.util.Map;

@Component
public class RiskCheckWorker implements JobHandler {
    private static final Logger log = LoggerFactory.getLogger(RiskCheckWorker.class);

    @Override
    public void handle(JobClient client, ActivatedJob job) throws Exception {
        Map<String, Object> vars = job.getVariablesAsMap();
        Integer creditScore = (Integer) vars.get("creditScore");
        log.info("RiskCheckWorker - Received Job: creditScore={}", creditScore);

        String riskLevel;
        if (creditScore >= 0 && creditScore < 50) {
            riskLevel = "HIGH";
        } else if (creditScore >= 50 && creditScore < 75) {
            riskLevel = "MEDIUM";
        } else {
            riskLevel = "LOW";
        }

        client
                .newCompleteCommand(job.getKey())
                .variables(Map.of(
                        "riskLevel", riskLevel,
                        "applicationStatus", "RISK_CHECKED"
                ))
                .send()
                .join();

        log.info("RiskCheckWorker - Job completed successfully");
    }
}
