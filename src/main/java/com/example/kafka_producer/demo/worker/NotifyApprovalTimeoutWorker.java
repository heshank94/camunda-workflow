package com.example.kafka_producer.demo.worker;

import io.camunda.client.api.response.ActivatedJob;
import io.camunda.client.api.worker.JobClient;
import io.camunda.client.api.worker.JobHandler;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.util.Map;

@Component
public class NotifyApprovalTimeoutWorker implements JobHandler {
    private static final Logger log = LoggerFactory.getLogger(NotifyApprovalTimeoutWorker.class);

    @Override
    public void handle(JobClient client, ActivatedJob job) throws Exception {
        Map<String, Object> vars = job.getVariablesAsMap();

        String applicationId = (String) vars.get("applicationId");
        log.info("NotifyApprovalTimeoutWorker - Approval timed out for applicationId={}", applicationId);

        client
                .newCompleteCommand(job.getKey())
                .variables(Map.of(
                        "applicationStatus", "NOTIFY_APPROVAL_TIMEOUT"
                ))
                .send()
                .join();

        log.info("NotifyApprovalTimeoutWorker - Sending rejection notification completed successfully");
    }
}
