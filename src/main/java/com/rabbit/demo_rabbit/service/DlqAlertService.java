package com.rabbit.demo_rabbit.service;

import com.rabbit.demo_rabbit.entity.DlqAlert;
import com.rabbit.demo_rabbit.repository.DlqAlertRepository;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Map;
import java.util.List;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.core.Message;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.server.ResponseStatusException;

/**
 * Records and logs operational alerts whenever messages fail into a Dead Letter Queue
 * or unconsumed messages are detected in a DLQ.
 */
@Service
public class DlqAlertService {

    private static final Logger LOGGER = LoggerFactory.getLogger(DlqAlertService.class);
    private static final int MAX_PAYLOAD_PREVIEW_CHARS = 2000;

    private final DlqAlertRepository dlqAlertRepository;
    private final Map<String, String> sourceQueueToDlq;

    public DlqAlertService(
            DlqAlertRepository dlqAlertRepository,
            @Value("${rabbitmq.queue.inventory}") String inventoryQueue,
            @Value("${rabbitmq.queue.inventory-dlq}") String inventoryDlq,
            @Value("${rabbitmq.queue.order-status}") String orderStatusQueue,
            @Value("${rabbitmq.queue.order-status-dlq}") String orderStatusDlq,
            @Value("${rabbitmq.queue.payment}") String paymentQueue,
            @Value("${rabbitmq.queue.payment-dlq}") String paymentDlq,
            @Value("${rabbitmq.queue.inventory-commit}") String inventoryCommitQueue,
            @Value("${rabbitmq.queue.inventory-commit-dlq}") String inventoryCommitDlq,
            @Value("${rabbitmq.queue.point}") String pointQueue,
            @Value("${rabbitmq.queue.point-dlq}") String pointDlq) {
        this.dlqAlertRepository = dlqAlertRepository;
        this.sourceQueueToDlq = Map.of(
                inventoryQueue, inventoryDlq,
                orderStatusQueue, orderStatusDlq,
                paymentQueue, paymentDlq,
                inventoryCommitQueue, inventoryCommitDlq,
                pointQueue, pointDlq);
    }

    @Transactional
    public DlqAlert recordFailureAlert(Message message, Throwable cause) {
        String sourceQueue = message.getMessageProperties().getConsumerQueue();
        String dlqName = sourceQueue != null
                ? sourceQueueToDlq.getOrDefault(sourceQueue, sourceQueue + "_dlq")
                : "unknown_dlq";
        String messageId = message.getMessageProperties().getMessageId();
        String routingKey = message.getMessageProperties().getReceivedRoutingKey();
        Throwable rootCause = unwrapCause(cause);
        String exceptionClass = rootCause != null ? rootCause.getClass().getName() : "UnknownException";
        String errorMessage = rootCause != null ? rootCause.getMessage() : null;
        String payloadPreview = buildPayloadPreview(message.getBody());

        LOGGER.error(
                "[DLQ ALERT] Message dead-lettered from queue={} to dlq={}, messageId={}, routingKey={}, error={}: {}",
                sourceQueue, dlqName, messageId, routingKey, exceptionClass, errorMessage);

        DlqAlert alert = new DlqAlert();
        alert.setDlqName(dlqName);
        alert.setSourceQueue(sourceQueue);
        alert.setAlertType("DEAD_LETTERED");
        alert.setMessageId(messageId);
        alert.setRoutingKey(routingKey);
        alert.setExceptionClass(exceptionClass);
        alert.setErrorMessage(errorMessage);
        alert.setPayloadPreview(payloadPreview);
        alert.setMessageCount(1L);
        alert.setAcknowledged(false);
        alert.setCreatedAt(Instant.now());
        return dlqAlertRepository.save(alert);
    }

    @Transactional
    public DlqAlert recordQueueDepthAlert(String dlqName, String sourceQueue, long messageCount) {
        LOGGER.error(
                "[DLQ ALERT] Dead letter queue '{}' (source '{}') contains {} unconsumed message(s) awaiting inspection/replay",
                dlqName, sourceQueue, messageCount);

        DlqAlert alert = new DlqAlert();
        alert.setDlqName(dlqName);
        alert.setSourceQueue(sourceQueue);
        alert.setAlertType("QUEUE_DEPTH");
        alert.setMessageCount(messageCount);
        alert.setErrorMessage("DLQ has " + messageCount + " message(s) awaiting inspection or replay");
        alert.setAcknowledged(false);
        alert.setCreatedAt(Instant.now());
        return dlqAlertRepository.save(alert);
    }

    public List<DlqAlert> getAlerts(boolean unacknowledgedOnly, String dlqName) {
        if (dlqName != null && !dlqName.isBlank()) {
            return unacknowledgedOnly
                    ? dlqAlertRepository.findByDlqNameAndAcknowledgedFalseOrderByIdDesc(dlqName)
                    : dlqAlertRepository.findByDlqNameOrderByIdDesc(dlqName);
        }
        return unacknowledgedOnly
                ? dlqAlertRepository.findByAcknowledgedFalseOrderByIdDesc()
                : dlqAlertRepository.findAllByOrderByIdDesc();
    }

    @Transactional
    public DlqAlert acknowledgeAlert(Long id) {
        DlqAlert alert = dlqAlertRepository.findById(id)
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "DLQ alert not found"));
        alert.setAcknowledged(true);
        alert.setAcknowledgedAt(Instant.now());
        return dlqAlertRepository.save(alert);
    }

    @Transactional
    public int acknowledgeAll() {
        List<DlqAlert> pending = dlqAlertRepository.findByAcknowledgedFalseOrderByIdDesc();
        Instant now = Instant.now();
        for (DlqAlert alert : pending) {
            alert.setAcknowledged(true);
            alert.setAcknowledgedAt(now);
        }
        dlqAlertRepository.saveAll(pending);
        return pending.size();
    }

    private static Throwable unwrapCause(Throwable throwable) {
        Throwable current = throwable;
        while (current != null && current.getCause() != null && current.getCause() != current) {
            if (!(current instanceof org.springframework.amqp.AmqpRejectAndDontRequeueException
                    || current.getClass().getSimpleName().equals("ListenerExecutionFailedException"))) {
                break;
            }
            current = current.getCause();
        }
        return current;
    }

    private static String buildPayloadPreview(byte[] body) {
        if (body == null || body.length == 0) {
            return "";
        }
        String raw = new String(body, StandardCharsets.UTF_8);
        if (raw.length() <= MAX_PAYLOAD_PREVIEW_CHARS) {
            return raw;
        }
        return raw.substring(0, MAX_PAYLOAD_PREVIEW_CHARS) + "...(truncated)";
    }
}
