package com.example.kafka_producer.demo.worker;

import io.camunda.client.api.response.ActivatedJob;
import io.camunda.client.api.worker.JobClient;
import io.camunda.client.api.worker.JobHandler;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.util.Map;

@Component
public class NotifyRejectionInitialWorker implements JobHandler {
    private static final Logger log = LoggerFactory.getLogger(NotifyRejectionInitialWorker.class);

    @Override
    public void handle(JobClient client, ActivatedJob job) throws Exception {
        Map<String, Object> vars = job.getVariablesAsMap();

        Integer requestedAmount = (Integer) vars.get("requestedAmount");
        String errorCode = (String) vars.get("errorCode");

        log.info("NotifyRejectionInitialWorker - Received Job | requestedAmount={}, errorCode={}", requestedAmount, errorCode);

        client
                .newCompleteCommand(job.getKey())
                .variables(Map.of(
                        "applicationStatus", "ENDED"
                ))
                .send()
                .join();

        log.info("NotifyRejectionInitialWorker - Sending rejection notification completed successfully");
    }
}
