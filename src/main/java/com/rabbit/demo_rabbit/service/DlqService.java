package com.rabbit.demo_rabbit.service;

import com.rabbit.demo_rabbit.dto.DlqMessageDto;
import com.rabbit.demo_rabbit.dto.DlqReplayCustomRequest;
import com.rabbit.demo_rabbit.dto.DlqReplayResponse;
import com.rabbit.demo_rabbit.dto.DlqSummaryDto;
import com.rabbit.demo_rabbit.publisher.ReliableRabbitPublisher;
import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.GetResponse;
import com.rabbitmq.client.LongString;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageBuilder;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.web.server.ResponseStatusException;

/**
 * Provides inspection, replay, and purge operations for RabbitMQ Dead Letter Queues.
 */
@Service
public class DlqService {

    private static final Logger LOGGER = LoggerFactory.getLogger(DlqService.class);
    private static final int MAX_LIMIT = 100;
    private static final String HEADER_REPLAY_COUNT = "x-replay-count";

    private final RabbitTemplate rabbitTemplate;
    private final ReliableRabbitPublisher reliableRabbitPublisher;
    private final Map<String, DlqTarget> dlqTargets;

    public DlqService(
            RabbitTemplate rabbitTemplate,
            ReliableRabbitPublisher reliableRabbitPublisher,
            @Value("${rabbitmq.exchange.order}") String orderExchange,
            @Value("${rabbitmq.queue.inventory}") String inventoryQueue,
            @Value("${rabbitmq.queue.inventory-dlq}") String inventoryDlq,
            @Value("${rabbitmq.routing.order-created}") String orderCreatedKey,
            @Value("${rabbitmq.queue.order-status}") String orderStatusQueue,
            @Value("${rabbitmq.queue.order-status-dlq}") String orderStatusDlq,
            @Value("${rabbitmq.queue.payment}") String paymentQueue,
            @Value("${rabbitmq.queue.payment-dlq}") String paymentDlq,
            @Value("${rabbitmq.routing.payment-requested}") String paymentRequestedKey,
            @Value("${rabbitmq.queue.inventory-commit}") String inventoryCommitQueue,
            @Value("${rabbitmq.queue.inventory-commit-dlq}") String inventoryCommitDlq,
            @Value("${rabbitmq.queue.point}") String pointQueue,
            @Value("${rabbitmq.queue.point-dlq}") String pointDlq,
            @Value("${rabbitmq.routing.order-confirmed}") String orderConfirmedKey) {
        this.rabbitTemplate = rabbitTemplate;
        this.reliableRabbitPublisher = reliableRabbitPublisher;

        Map<String, DlqTarget> targets = new LinkedHashMap<>();
        targets.put(inventoryDlq, new DlqTarget(inventoryQueue, orderExchange, orderCreatedKey));
        targets.put(orderStatusDlq, new DlqTarget(orderStatusQueue, "", orderStatusQueue));
        targets.put(paymentDlq, new DlqTarget(paymentQueue, orderExchange, paymentRequestedKey));
        targets.put(inventoryCommitDlq, new DlqTarget(inventoryCommitQueue, "", inventoryCommitQueue));
        targets.put(pointDlq, new DlqTarget(pointQueue, orderExchange, orderConfirmedKey));
        this.dlqTargets = Map.copyOf(targets);
    }

    public List<DlqSummaryDto> listQueues() {
        return rabbitTemplate.execute(channel -> {
            List<DlqSummaryDto> summaries = new ArrayList<>();
            for (Map.Entry<String, DlqTarget> entry : dlqTargets.entrySet()) {
                String dlqName = entry.getKey();
                AMQP.Queue.DeclareOk declareOk = channel.queueDeclarePassive(dlqName);
                summaries.add(new DlqSummaryDto(
                        dlqName,
                        entry.getValue().sourceQueue(),
                        declareOk.getMessageCount(),
                        declareOk.getConsumerCount()));
            }
            return summaries;
        });
    }

    public List<DlqMessageDto> inspectMessages(String dlqName, int limit) {
        DlqTarget target = requireTarget(dlqName);
        int boundedLimit = clampLimit(limit);

        return rabbitTemplate.execute(channel -> {
            List<DlqMessageDto> inspected = new ArrayList<>();
            long lastDeliveryTag = 0L;
            try {
                for (int i = 0; i < boundedLimit; i++) {
                    GetResponse response = channel.basicGet(dlqName, false);
                    if (response == null) {
                        break;
                    }
                    lastDeliveryTag = response.getEnvelope().getDeliveryTag();
                    inspected.add(toDto(dlqName, target.sourceQueue(), response));
                }
            } finally {
                if (lastDeliveryTag > 0L) {
                    channel.basicNack(lastDeliveryTag, true, true);
                }
            }
            return inspected;
        });
    }

    public DlqReplayResponse replayMessages(String dlqName, int limit, boolean useOriginalExchange) {
        DlqTarget target = requireTarget(dlqName);
        int boundedLimit = clampLimit(limit);

        return rabbitTemplate.execute(channel -> {
            List<String> replayedIds = new ArrayList<>();
            String lastExchange = "";
            String lastRoutingKey = target.sourceQueue();

            for (int i = 0; i < boundedLimit; i++) {
                GetResponse response = channel.basicGet(dlqName, false);
                if (response == null) {
                    break;
                }
                long deliveryTag = response.getEnvelope().getDeliveryTag();
                try {
                    Map<String, Object> rawHeaders = response.getProps().getHeaders();
                    String targetExchange = "";
                    String targetRoutingKey = firstNonBlank(
                            headerAsString(rawHeaders, "x-first-death-queue"),
                            target.sourceQueue());

                    if (useOriginalExchange) {
                        String deathExchange = headerAsString(rawHeaders, "x-first-death-exchange");
                        String deathRoutingKey = firstRoutingKeyFromXDeath(rawHeaders);
                        if (deathExchange != null && !deathExchange.isBlank() && deathRoutingKey != null) {
                            targetExchange = deathExchange;
                            targetRoutingKey = deathRoutingKey;
                        } else {
                            targetExchange = target.defaultExchange();
                            targetRoutingKey = target.defaultRoutingKey();
                        }
                    }

                    Message replayMessage = buildReplayMessage(
                            response.getBody(),
                            response.getProps(),
                            null);

                    reliableRabbitPublisher.sendAndConfirm(targetExchange, targetRoutingKey, replayMessage);
                    channel.basicAck(deliveryTag, false);

                    lastExchange = targetExchange;
                    lastRoutingKey = targetRoutingKey;
                    replayedIds.add(response.getProps().getMessageId());
                    LOGGER.info("Replayed message from dlq={} to exchange='{}', routingKey='{}', messageId={}",
                            dlqName, targetExchange, targetRoutingKey, response.getProps().getMessageId());
                } catch (Exception ex) {
                    channel.basicNack(deliveryTag, false, true);
                    throw ex;
                }
            }

            long remaining = channel.queueDeclarePassive(dlqName).getMessageCount();
            return new DlqReplayResponse(
                    dlqName,
                    lastExchange,
                    lastRoutingKey,
                    replayedIds.size(),
                    remaining,
                    replayedIds);
        });
    }

    public DlqReplayResponse replayOneWithFixedPayload(String dlqName, DlqReplayCustomRequest request) {
        DlqTarget target = requireTarget(dlqName);
        if (request == null || request.getPayload() == null) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Replacement payload is required");
        }

        return rabbitTemplate.execute(channel -> {
            GetResponse response = channel.basicGet(dlqName, false);
            if (response == null) {
                throw new ResponseStatusException(HttpStatus.NOT_FOUND, "No messages available in DLQ: " + dlqName);
            }
            long deliveryTag = response.getEnvelope().getDeliveryTag();
            try {
                String targetExchange = request.getTargetExchange() != null ? request.getTargetExchange() : "";
                String targetRoutingKey;
                if (request.getTargetRoutingKey() != null && !request.getTargetRoutingKey().isBlank()) {
                    targetRoutingKey = request.getTargetRoutingKey();
                } else if (request.getTargetQueue() != null && !request.getTargetQueue().isBlank()) {
                    targetRoutingKey = request.getTargetQueue();
                } else {
                    targetRoutingKey = target.sourceQueue();
                }

                String contentType = (request.getContentType() != null && !request.getContentType().isBlank())
                        ? request.getContentType()
                        : MessageProperties.CONTENT_TYPE_JSON;

                Message replayMessage = buildReplayMessage(
                        request.getPayload().getBytes(StandardCharsets.UTF_8),
                        response.getProps(),
                        contentType);

                reliableRabbitPublisher.sendAndConfirm(targetExchange, targetRoutingKey, replayMessage);
                channel.basicAck(deliveryTag, false);

                long remaining = channel.queueDeclarePassive(dlqName).getMessageCount();
                LOGGER.info("Replayed fixed payload from dlq={} to exchange='{}', routingKey='{}'",
                        dlqName, targetExchange, targetRoutingKey);
                return new DlqReplayResponse(
                        dlqName,
                        targetExchange,
                        targetRoutingKey,
                        1,
                        remaining,
                        List.of(String.valueOf(response.getProps().getMessageId())));
            } catch (Exception ex) {
                channel.basicNack(deliveryTag, false, true);
                throw ex;
            }
        });
    }

    public long purgeDlq(String dlqName) {
        requireTarget(dlqName);
        Long purged = rabbitTemplate.execute(channel -> (long) channel.queuePurge(dlqName).getMessageCount());
        long count = purged != null ? purged : 0L;
        LOGGER.warn("Purged {} message(s) from dlq={}", count, dlqName);
        return count;
    }

    private DlqTarget requireTarget(String dlqName) {
        DlqTarget target = dlqTargets.get(dlqName);
        if (target == null) {
            throw new ResponseStatusException(HttpStatus.NOT_FOUND, "Unknown DLQ: " + dlqName);
        }
        return target;
    }

    private static int clampLimit(int limit) {
        if (limit < 1) {
            return 1;
        }
        return Math.min(limit, MAX_LIMIT);
    }

    private static Message buildReplayMessage(byte[] body, AMQP.BasicProperties props, String overrideContentType) {
        MessageProperties mp = new MessageProperties();
        String contentType = overrideContentType != null ? overrideContentType : props.getContentType();
        if (contentType != null) {
            mp.setContentType(contentType);
        }
        if (props.getContentEncoding() != null) {
            mp.setContentEncoding(props.getContentEncoding());
        }
        if (props.getMessageId() != null) {
            mp.setMessageId(props.getMessageId());
        }
        if (props.getCorrelationId() != null) {
            mp.setCorrelationId(props.getCorrelationId());
        }
        if (props.getType() != null) {
            mp.setType(props.getType());
        }

        int previousReplays = 0;
        if (props.getHeaders() != null) {
            for (Map.Entry<String, Object> entry : props.getHeaders().entrySet()) {
                String key = entry.getKey();
                if ("x-death".equals(key) || key.startsWith("x-first-death-")) {
                    continue;
                }
                if (HEADER_REPLAY_COUNT.equals(key) && entry.getValue() instanceof Number num) {
                    previousReplays = num.intValue();
                    continue;
                }
                mp.setHeader(key, normalizeAmqpValue(entry.getValue()));
            }
        }
        mp.setHeader(HEADER_REPLAY_COUNT, previousReplays + 1);
        return MessageBuilder.withBody(body).andProperties(mp).build();
    }

    private static DlqMessageDto toDto(String dlqName, String sourceQueue, GetResponse response) {
        AMQP.BasicProperties props = response.getProps();
        Map<String, Object> normalizedHeaders = normalizeHeaders(props.getHeaders());
        Integer replayCount = null;
        Object rawReplay = normalizedHeaders.get(HEADER_REPLAY_COUNT);
        if (rawReplay instanceof Number num) {
            replayCount = num.intValue();
        }
        return new DlqMessageDto(
                dlqName,
                sourceQueue,
                response.getEnvelope().getDeliveryTag(),
                response.getEnvelope().isRedeliver(),
                props.getMessageId(),
                props.getContentType(),
                response.getEnvelope().getExchange(),
                response.getEnvelope().getRoutingKey(),
                replayCount,
                headerAsString(props.getHeaders(), "x-first-death-queue"),
                headerAsString(props.getHeaders(), "x-first-death-exchange"),
                headerAsString(props.getHeaders(), "x-first-death-reason"),
                normalizedHeaders,
                new String(response.getBody(), StandardCharsets.UTF_8));
    }

    private static Map<String, Object> normalizeHeaders(Map<String, Object> headers) {
        Map<String, Object> result = new LinkedHashMap<>();
        if (headers == null) {
            return result;
        }
        for (Map.Entry<String, Object> entry : headers.entrySet()) {
            result.put(entry.getKey(), normalizeAmqpValue(entry.getValue()));
        }
        return result;
    }

    @SuppressWarnings("unchecked")
    private static Object normalizeAmqpValue(Object value) {
        if (value == null) {
            return null;
        }
        if (value instanceof LongString ls) {
            return ls.toString();
        }
        if (value instanceof Date date) {
            return date.toInstant().toString();
        }
        if (value instanceof byte[] bytes) {
            return new String(bytes, StandardCharsets.UTF_8);
        }
        if (value instanceof Map<?, ?> map) {
            Map<String, Object> normalized = new LinkedHashMap<>();
            for (Map.Entry<?, ?> entry : map.entrySet()) {
                normalized.put(String.valueOf(entry.getKey()), normalizeAmqpValue(entry.getValue()));
            }
            return normalized;
        }
        if (value instanceof List<?> list) {
            List<Object> normalized = new ArrayList<>(list.size());
            for (Object item : list) {
                normalized.add(normalizeAmqpValue(item));
            }
            return normalized;
        }
        return value;
    }

    private static String headerAsString(Map<String, Object> headers, String key) {
        if (headers == null) {
            return null;
        }
        Object val = headers.get(key);
        if (val == null) {
            return null;
        }
        return val instanceof LongString ls ? ls.toString() : val.toString();
    }

    @SuppressWarnings("unchecked")
    private static String firstRoutingKeyFromXDeath(Map<String, Object> headers) {
        if (headers == null) {
            return null;
        }
        Object xDeathObj = headers.get("x-death");
        if (!(xDeathObj instanceof List<?> deathList) || deathList.isEmpty()) {
            return null;
        }
        Object first = deathList.get(0);
        if (!(first instanceof Map<?, ?> firstMap)) {
            return null;
        }
        Object routingKeys = firstMap.get("routing-keys");
        if (routingKeys instanceof List<?> keys && !keys.isEmpty()) {
            Object key = keys.get(0);
            return key instanceof LongString ls ? ls.toString() : String.valueOf(key);
        }
        return null;
    }

    private static String firstNonBlank(String primary, String fallback) {
        return (primary != null && !primary.isBlank()) ? primary : fallback;
    }

    private record DlqTarget(String sourceQueue, String defaultExchange, String defaultRoutingKey) {
    }
}
