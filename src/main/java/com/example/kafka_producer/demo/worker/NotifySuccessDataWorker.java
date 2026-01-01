package com.example.kafka_producer.demo.worker;

import io.camunda.client.api.response.ActivatedJob;
import io.camunda.client.api.worker.JobClient;
import io.camunda.client.api.worker.JobHandler;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.util.Map;

@Component
public class NotifySuccessDataWorker implements JobHandler {
    private static final Logger log = LoggerFactory.getLogger(NotifySuccessDataWorker.class);

    @Override
    public void handle(JobClient client, ActivatedJob job) throws Exception {
        Map<String, Object> vars = job.getVariablesAsMap();

        String applicationId = (String) vars.get("applicationId");
        log.info("NotifySuccessDataWorker - applicationId={}", applicationId);

        client
                .newCompleteCommand(job.getKey())
                .variables(Map.of(
                        "applicationStatus", "APPROVED"
                ))
                .send()
                .join();

        log.info("NotifySuccessDataWorker - Job completed successfully");
    }
}
