package com.electric_titans.notificationservice.service.impl;

import com.electric_titans.common.event.PaymentSuccessEvent;
import com.electric_titans.common.event.ReconciliationEvent;
import com.electric_titans.common.event.TransactionCreatedEvent;
import com.electric_titans.common.event.UserCreatedEvent;
import com.electric_titans.notificationservice.entity.User;
import com.electric_titans.notificationservice.repository.UserRepository;
import com.electric_titans.notificationservice.service.MailService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;
import sendinblue.ApiClient;
import sendinblue.ApiException;
import sendinblue.Configuration;
import sendinblue.auth.ApiKeyAuth;
import sibApi.TransactionalEmailsApi;
import sibModel.SendSmtpEmail;
import sibModel.SendSmtpEmailSender;
import sibModel.SendSmtpEmailTo;

import java.text.DecimalFormat;
import java.time.Instant;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

@Slf4j
@Service
@RequiredArgsConstructor
public class MailServiceImpl implements MailService {

    private final UserRepository userRepository;

    @Value("${brevo.api-key}")
    private String brevoApiKey;

    @Value("${brevo.sender-email}")
    private String senderEmail;

    @Value("${brevo.sender-name}")
    private String senderName;

    @Value("${brevo.template.user-created}")
    private Long templateUserCreated;

    @Value("${brevo.template.transaction-created}")
    private Long templateTransactionCreated;

    @Value("${brevo.template.payment-succeeded}")
    private Long templatePaymentSucceeded;

    @Value("${brevo.template.reconciliation-finished}")
    private Long templateReconciliationFinished;

    private TransactionalEmailsApi getApiInstance() {
        ApiClient defaultClient = Configuration.getDefaultApiClient();
        ApiKeyAuth apiKey = (ApiKeyAuth) defaultClient.getAuthentication("api-key");
        apiKey.setApiKey(brevoApiKey);
        return new TransactionalEmailsApi();
    }

    @Override
    @KafkaListener(topics = "USER-CREATED", groupId = "${spring.kafka.consumer.group-id}")
    public String userCreatedEmail(UserCreatedEvent userCreatedEvent) {
        log.debug("userCreatedEmail({})", userCreatedEvent.getEmail());

        Map<String, Object> params = new HashMap<>();
        params.put("fullName", userCreatedEvent.getName());

        return sendEmail(userCreatedEvent.getEmail(), "Welcome to Wallet Service", templateUserCreated, params);
    }

    @Override
    @KafkaListener(topics = { "DEPOSIT-REQUEST", "WITHDRAW-REQUEST",
            "TRANSFER-REQUEST" }, groupId = "${spring.kafka.consumer.group-id}")
    public String transactionCreatedEmail(TransactionCreatedEvent transactionCreatedEvent) {
        log.debug("transactionCreatedEmail({})", transactionCreatedEvent.getTransactionId());
        User user = userRepository.findByCustomerId(transactionCreatedEvent.getCustomerId()).orElse(null);
        if (user == null) {
            log.warn("User not found for customerId: {}, skipping email", transactionCreatedEvent.getCustomerId());
            return "User not found";
        }

        String email = user.getEmail();
        String middleName = user.getMiddleName() == null ? "" : user.getMiddleName().concat(" ");
        String fullName = user.getFirstName().concat(" ").concat(middleName).concat(user.getLastName());
        String amount = formatAmount(transactionCreatedEvent.getAmount());

        Map<String, Object> params = new HashMap<>();
        params.put("name", fullName);
        params.put("amount", amount);
        params.put("currency", transactionCreatedEvent.getCurrency());
        params.put("paymentMethod", "Card");

        return sendEmail(email, "Transaction Created", templateTransactionCreated, params);
    }

    @Override
    @KafkaListener(topics = { "DEPOSIT-SUCCESS", "WITHDRAW-SUCCESS",
            "TRANSFER-SUCCESS" }, groupId = "${spring.kafka.consumer.group-id}")
    public String paymentSucceededEmail(PaymentSuccessEvent paymentSuccessEvent) {
        log.debug("paymentSucceededEmail({})", paymentSuccessEvent.getTransactionId());
        User user = userRepository.findByCustomerId(paymentSuccessEvent.getCustomerId()).orElse(null);
        if (user == null) {
            log.warn("User not found for customerId: {}, skipping email", paymentSuccessEvent.getCustomerId());
            return "User not found";
        }

        String email = user.getEmail();
        String middleName = user.getMiddleName() == null ? "" : user.getMiddleName().concat(" ");
        String fullName = user.getFirstName().concat(" ").concat(middleName).concat(user.getLastName());
        String amount = formatAmount(paymentSuccessEvent.getTransactionAmount());

        Map<String, Object> params = new HashMap<>();
        params.put("amount", amount);
        params.put("name", fullName);
        params.put("date", Instant.now().toString());

        return sendEmail(email, "Payment Succeeded", templatePaymentSucceeded, params);
    }

    @Override
    @KafkaListener(topics = "RECONCILIATION-FINISHED", groupId = "${spring.kafka.consumer.group-id}")
    public String reconciliationFinishedEmail(ReconciliationEvent reconciliationEvent) {
        log.debug("reconciliationFinishedEmail({})", reconciliationEvent.getCustomerId());
        User user = userRepository.findByCustomerId(reconciliationEvent.getCustomerId()).orElse(null);
        if (user == null) {
            log.warn("User not found for customerId: {}, skipping email", reconciliationEvent.getCustomerId());
            return "User not found";
        }

        String email = user.getEmail();
        String middleName = user.getMiddleName() == null ? "" : user.getMiddleName().concat(" ");
        String fullName = user.getFirstName().concat(" ").concat(middleName).concat(user.getLastName());

        StringBuilder reconciliationStatus = new StringBuilder();
        if (reconciliationEvent.getStatus().equalsIgnoreCase("RECONCILED"))
            reconciliationStatus.append("Reconciled");
        else if (reconciliationEvent.getStatus().equalsIgnoreCase("FINISHED_WITH_DISCREPANCY"))
            reconciliationStatus.append("Finished With Discrepancy");
        else
            reconciliationStatus.append("Failed");

        String amount = formatAmount(reconciliationEvent.getAmount());

        Map<String, Object> params = new HashMap<>();
        params.put("status", reconciliationStatus.toString());
        params.put("amount", amount);
        params.put("currency", reconciliationEvent.getCurrency());
        params.put("name", fullName);
        params.put("date", reconciliationEvent.getDate().toString());

        return sendEmail(email, "Reconciliation Finished", templateReconciliationFinished, params);
    }

    private String sendEmail(String toEmail, String subject, Long templateId, Map<String, Object> params) {
        try {
            TransactionalEmailsApi apiInstance = getApiInstance();

            SendSmtpEmailSender sender = new SendSmtpEmailSender();
            sender.setEmail(senderEmail);
            sender.setName(senderName);

            SendSmtpEmailTo to = new SendSmtpEmailTo();
            to.setEmail(toEmail);

            SendSmtpEmail sendSmtpEmail = new SendSmtpEmail();
            sendSmtpEmail.setSender(sender);
            sendSmtpEmail.setTo(Collections.singletonList(to));
            sendSmtpEmail.setSubject(subject);
            sendSmtpEmail.setTemplateId(templateId);
            sendSmtpEmail.setParams(params);

            var response = apiInstance.sendTransacEmail(sendSmtpEmail);
            log.info("Email sent successfully to {}, messageId: {}", toEmail, response.getMessageId());
            return response.getMessageId();
        } catch (ApiException e) {
            log.error("Failed to send email to {}: {}", toEmail, e.getMessage());
            return "Error: " + e.getMessage();
        }
    }

    private String formatAmount(Long amount) {
        double decimalAmount = amount / 100.0;
        DecimalFormat df = new DecimalFormat("0.00");
        return df.format(decimalAmount);
    }
}
