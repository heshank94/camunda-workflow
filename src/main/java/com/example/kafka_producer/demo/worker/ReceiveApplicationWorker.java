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
public class ReceiveApplicationWorker implements JobHandler {
    private static final Logger log = LoggerFactory.getLogger(ReceiveApplicationWorker.class);

    @Override
    public void handle(JobClient client, ActivatedJob job) throws Exception {
        Map<String, Object> vars = job.getVariablesAsMap();
        String applicationId = (String) vars.get("applicationId");
        String applicantId = (String) vars.get("applicantId");

        String receivedAt = Instant.now().toString();
        log.info("ReceiveApplicationWorker - Received Job: applicationId={}, applicantId={}, receivedAt={}",
                applicationId, applicantId, receivedAt);

        client
                .newCompleteCommand(job.getKey())
                .variables(Map.of(
                        "applicationStartTime", receivedAt,
                        "applicationStatus", "RECEIVED"
                ))
                .send()
                .join();

        log.info("ReceiveApplicationWorker - Job completed successfully");
    }
}
