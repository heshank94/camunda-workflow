package com.example.kafka_producer.demo.worker;

import io.camunda.client.api.response.ActivatedJob;
import io.camunda.client.api.worker.JobClient;
import io.camunda.client.api.worker.JobHandler;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.util.Map;

@Component
public class NotifyRiskRejectionWorker implements JobHandler {
    private static final Logger log = LoggerFactory.getLogger(NotifyRiskRejectionWorker.class);

    @Override
    public void handle(JobClient client, ActivatedJob job) throws Exception {
        Map<String, Object> vars = job.getVariablesAsMap();

        String riskLevel = (String) vars.get("riskLevel");
        Boolean fraudSuspected = (Boolean) vars.get("fraudSuspected");
        log.info("NotifyRiskRejectionWorker - Received Job | riskLevel={}, fraudSuspected={}", riskLevel, fraudSuspected);

        client
                .newCompleteCommand(job.getKey())
                .variables(Map.of(
                        "applicationStatus", "ENDED"
                ))
                .send()
                .join();

        log.info("NotifyRiskRejectionWorker - Sending rejection notification completed successfully");
    }
}
