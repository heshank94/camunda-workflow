package com.example.kafka_producer.demo.controller;

import io.camunda.client.CamundaClient;
import org.springframework.http.ResponseEntity;
import org.springframework.security.access.prepost.PreAuthorize;
import org.springframework.web.bind.annotation.*;

import java.util.Map;

@RestController
@RequestMapping("/api/application")
public class ApplicationController {

    private final CamundaClient camundaClient;

    public ApplicationController(CamundaClient camundaClient) {
        this.camundaClient = camundaClient;
    }

    @PreAuthorize("hasRole('Librarian')")
    @PostMapping("/start")
    public ResponseEntity<Void> start(@RequestBody Map<String, Object> payload) {

        camundaClient
                .newCreateInstanceCommand()
                .bpmnProcessId("loan_approval_demo")
                .latestVersion()
                .variables(payload)
                .send()
                .join();

        return ResponseEntity.accepted().build();
    }

    @PreAuthorize("hasRole('FieldOfficer')")
    @PostMapping("/{applicationId}/approve")
    public ResponseEntity<Void> approve(@PathVariable String applicationId) {

        camundaClient
                .newPublishMessageCommand()
                .messageName("approval-response")
                .correlationKey(applicationId)
                .variables(Map.of(
                        "applicationStatus", "APPROVED_BY_FIELD_OFFICER"
                ))
                .send()
                .join();

        return ResponseEntity.ok().build();
    }
}
