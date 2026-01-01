package com.example.kafka_producer.demo.config;

import com.example.kafka_producer.demo.worker.*;
import io.camunda.client.CamundaClient;
import jakarta.annotation.PostConstruct;
import org.springframework.stereotype.Component;

/**
 * @author Heshan Karunaratne
 */
@Component
public class WorkerStarterCrm {

    private final CamundaClient camundaClient;
    private final ReceiveApplicationWorker receiveApplicationWorker;
    private final ValidateApplicationWorker validateApplicationWorker;
    private final NotifyRejectionInitialWorker notifyRejectionInitialWorker;
    private final EnrichApplicationDataWorker enrichApplicationDataWorker;
    private final FraudCheckWorker fraudCheckWorker;
    private final RiskCheckWorker riskCheckWorker;
    private final NotifyRiskRejectionWorker notifyRiskRejectionWorker;
    private final DisburseApplicationDataWorker disburseApplicationDataWorker;
    private final NotifySuccessDataWorker notifySuccessDataWorker;
    private final ReverseDisbursementDataWorker reverseDisbursementDataWorker;
    private final NotifyApprovalTimeoutWorker notifyApprovalTimeoutWorker;

    public WorkerStarterCrm(CamundaClient camundaClient, ReceiveApplicationWorker receiveApplicationWorker, ValidateApplicationWorker validateApplicationWorker, NotifyRejectionInitialWorker notifyRejectionInitialWorker, EnrichApplicationDataWorker enrichApplicationDataWorker, FraudCheckWorker fraudCheckWorker, RiskCheckWorker riskCheckWorker, NotifyRiskRejectionWorker notifyRiskRejectionWorker, DisburseApplicationDataWorker disburseApplicationDataWorker, NotifySuccessDataWorker notifySuccessDataWorker, ReverseDisbursementDataWorker reverseDisbursementDataWorker, NotifyApprovalTimeoutWorker notifyApprovalTimeoutWorker) {
        this.camundaClient = camundaClient;
        this.receiveApplicationWorker = receiveApplicationWorker;
        this.validateApplicationWorker = validateApplicationWorker;
        this.notifyRejectionInitialWorker = notifyRejectionInitialWorker;
        this.enrichApplicationDataWorker = enrichApplicationDataWorker;
        this.fraudCheckWorker = fraudCheckWorker;
        this.riskCheckWorker = riskCheckWorker;
        this.notifyRiskRejectionWorker = notifyRiskRejectionWorker;
        this.disburseApplicationDataWorker = disburseApplicationDataWorker;
        this.notifySuccessDataWorker = notifySuccessDataWorker;
        this.reverseDisbursementDataWorker = reverseDisbursementDataWorker;
        this.notifyApprovalTimeoutWorker = notifyApprovalTimeoutWorker;
    }

    @PostConstruct
    public void startWorker() {
        camundaClient.newWorker().jobType("receive-application").handler(receiveApplicationWorker).open();
        camundaClient.newWorker().jobType("validate-application").handler(validateApplicationWorker).open();
        camundaClient.newWorker().jobType("notify-rejection-initial").handler(notifyRejectionInitialWorker).open();
        camundaClient.newWorker().jobType("enrich-application-data").handler(enrichApplicationDataWorker).open();
        camundaClient.newWorker().jobType("fraud-check").handler(fraudCheckWorker).open();
        camundaClient.newWorker().jobType("risk-check").handler(riskCheckWorker).open();
        camundaClient.newWorker().jobType("notify-risk-rejection").handler(notifyRiskRejectionWorker).open();
        camundaClient.newWorker().jobType("disburse-application").handler(disburseApplicationDataWorker).open();
        camundaClient.newWorker().jobType("notify-success").handler(notifySuccessDataWorker).open();
        camundaClient.newWorker().jobType("reverse-application").handler(reverseDisbursementDataWorker).open();
        camundaClient.newWorker().jobType("notify-approval-timeout").handler(notifyApprovalTimeoutWorker).open();
    }

}
