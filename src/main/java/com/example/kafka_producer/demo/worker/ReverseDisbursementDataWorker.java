package com.example.kafka_producer.demo.worker;

import io.camunda.client.api.response.ActivatedJob;
import io.camunda.client.api.worker.JobClient;
import io.camunda.client.api.worker.JobHandler;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.util.Map;

@Component
public class ReverseDisbursementDataWorker implements JobHandler {
    private static final Logger log = LoggerFactory.getLogger(ReverseDisbursementDataWorker.class);

    @Override
    public void handle(JobClient client, ActivatedJob job) throws Exception {
        Map<String, Object> vars = job.getVariablesAsMap();

        String applicationId = (String) vars.get("applicationId");
        Integer requestAmount = (Integer) vars.get("requestAmount");
        log.info("ReverseDisbursementDataWorker - applicationId={}, requestAmount={}", applicationId, requestAmount);

        client
                .newCompleteCommand(job.getKey())
                .variables(Map.of(
                        "applicationStatus", "REVERSED"
                ))
                .send()
                .join();

        log.info("ReverseDisbursementDataWorker - Job completed successfully");
    }
}
