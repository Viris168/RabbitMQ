package com.rabbit.demo_rabbit.service;

import com.rabbit.demo_rabbit.dto.OrderConfirmedEvent;
import com.rabbit.demo_rabbit.dto.OrderCreatedEvent;
import com.rabbit.demo_rabbit.dto.PaymentRequestedEvent;
import com.rabbit.demo_rabbit.dto.PaymentResultEvent;
import com.rabbit.demo_rabbit.dto.StockEvent;
import com.rabbit.demo_rabbit.entity.OrderEntity;
import com.rabbit.demo_rabbit.entity.OrderStatus;
import com.rabbit.demo_rabbit.entity.Product;
import com.rabbit.demo_rabbit.entity.UserEntity;
import com.rabbit.demo_rabbit.repository.OrderRepository;
import com.rabbit.demo_rabbit.repository.ProductRepository;
import com.rabbit.demo_rabbit.repository.UserRepository;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Optional;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.support.converter.MessageConversionException;
import org.springframework.stereotype.Component;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/**
 * Parses incoming RabbitMQ messages supporting both Spring AMQP DTO payloads and
 * raw JSON / event-envelope payloads published manually via the RabbitMQ management UI.
 */
@Component
public class EventMessageParser {

    private final JsonMapper jsonMapper = JsonMapper.builder().build();
    private final OrderRepository orderRepository;
    private final ProductRepository productRepository;
    private final UserRepository userRepository;

    public EventMessageParser(
            OrderRepository orderRepository,
            ProductRepository productRepository,
            UserRepository userRepository) {
        this.orderRepository = orderRepository;
        this.productRepository = productRepository;
        this.userRepository = userRepository;
    }

    public Object parse(Message message) {
        String raw = new String(message.getBody(), StandardCharsets.UTF_8);
        JsonNode root;
        try {
            root = jsonMapper.readTree(raw);
        } catch (Exception ex) {
            throw new MessageConversionException("Malformed JSON message body", ex);
        }

        if (root == null || !root.isObject()) {
            throw new MessageConversionException("Message body must be a JSON object");
        }

        String envelopeEventId = stringField(root, "eventId");
        if (envelopeEventId == null || envelopeEventId.isBlank()) {
            envelopeEventId = message.getMessageProperties().getMessageId();
        }

        if (root.has("type") && root.has("data") && root.get("data").isObject()) {
            return parseEnvelope(stringField(root, "type"), envelopeEventId, root.get("data"));
        }

        String typeId = headerAsString(message.getMessageProperties().getHeader("__TypeId__"));
        String routingKey = message.getMessageProperties().getReceivedRoutingKey();
        Object parsed = parseFlatDto(root, typeId, routingKey);
        attachEventIdIfMissing(parsed, envelopeEventId);
        return parsed;
    }

    private Object parseEnvelope(String type, String eventId, JsonNode data) {
        if (type == null) {
            throw new MessageConversionException("Envelope missing 'type' field");
        }
        return switch (type) {
            case "order.created" -> parseOrderCreatedEnvelope(eventId, data);
            case "payment.succeeded", "payment.failed" ->
                    parsePaymentResultEnvelope(eventId, "payment.succeeded".equals(type), data);
            case "payment.requested" -> parseDto(data, PaymentRequestedEvent.class);
            case "order.confirmed" -> parseDto(data, OrderConfirmedEvent.class);
            case "stock.reserved", "stock.failed", "stock.released", "stock.expired" -> {
                StockEvent ev = parseDto(data, StockEvent.class);
                if (ev.getEventType() == null) {
                    ev.setEventType(type);
                }
                if (eventId != null) {
                    ev.setEventId(eventId);
                }
                yield ev;
            }
            default -> throw new MessageConversionException("Unsupported envelope event type: " + type);
        };
    }

    private OrderCreatedEvent parseOrderCreatedEnvelope(String eventId, JsonNode data) {
        String orderRef = stringField(data, "orderId");
        String userRef = stringField(data, "userId");
        String productRef = stringField(data, "productId");
        Integer quantity = intField(data, "quantity");

        if (data.has("items") && data.get("items").isArray() && !data.get("items").isEmpty()) {
            JsonNode firstItem = data.get("items").get(0);
            if (productRef == null) {
                productRef = stringField(firstItem, "productId");
            }
            if (quantity == null) {
                quantity = intField(firstItem, "qty");
                if (quantity == null) {
                    quantity = intField(firstItem, "quantity");
                }
            }
        }

        UserEntity user = resolveUser(userRef).orElse(null);
        Product product = resolveProduct(productRef).orElse(null);
        OrderEntity order = resolveOrder(orderRef).orElse(null);

        if (order == null && orderRef != null && user != null && product != null && quantity != null && quantity > 0) {
            OrderEntity created = new OrderEntity();
            created.setOrderCode(orderRef);
            created.setUser(user);
            created.setProduct(product);
            created.setQuantity(quantity);
            created.setTotalAmount(product.getPrice().multiply(BigDecimal.valueOf(quantity)));
            created.setStatus(OrderStatus.PENDING);
            created.setCreatedAt(Instant.now());
            order = orderRepository.save(created);
        }

        Long orderId = order != null ? order.getId() : parseLongOrNull(orderRef);
        Long userId = user != null ? user.getId() : parseLongOrNull(userRef);
        Long productId = product != null ? product.getId() : parseLongOrNull(productRef);

        if (orderId == null || productId == null || quantity == null) {
            throw new MessageConversionException("Invalid order.created envelope payload: " + data);
        }

        OrderCreatedEvent event = new OrderCreatedEvent(orderId, userId, productId, quantity);
        if (eventId != null) {
            event.setEventId(eventId);
        }
        return event;
    }

    private PaymentResultEvent parsePaymentResultEnvelope(String eventId, boolean succeeded, JsonNode data) {
        String orderRef = stringField(data, "orderId");
        OrderEntity order = resolveOrder(orderRef).orElse(null);
        Long orderId = order != null ? order.getId() : parseLongOrNull(orderRef);
        if (orderId == null) {
            throw new MessageConversionException("Cannot resolve orderId from payment envelope: " + orderRef);
        }

        String userRef = stringField(data, "userId");
        Long userId = resolveUser(userRef).map(UserEntity::getId)
                .orElseGet(() -> order != null ? order.getUser().getId() : parseLongOrNull(userRef));

        BigDecimal amount = BigDecimal.ZERO;
        if (data.has("amount") && !data.get("amount").isNull()) {
            JsonNode amtNode = data.get("amount");
            amount = amtNode.isNumber() ? amtNode.decimalValue() : new BigDecimal(amtNode.asString());
        } else if (order != null) {
            amount = order.getTotalAmount();
        }

        String txId = stringField(data, "gatewayTransactionId");
        if (txId == null) {
            txId = stringField(data, "paymentId");
        }
        String reason = stringField(data, "reason");
        if (reason == null) {
            reason = succeeded ? "Payment approved" : "Payment failed";
        }

        PaymentResultEvent event = new PaymentResultEvent(succeeded, orderId, userId, amount, txId, reason);
        if (eventId != null) {
            event.setEventId(eventId);
        }
        return event;
    }

    private Object parseFlatDto(JsonNode root, String typeId, String routingKey) {
        if (typeId != null) {
            try {
                Class<?> clazz = Class.forName(typeId);
                return parseDto(root, clazz);
            } catch (ClassNotFoundException ex) {
                throw new MessageConversionException("Unknown __TypeId__: " + typeId, ex);
            }
        }
        if (root.has("eventType") || (routingKey != null && routingKey.startsWith("stock."))) {
            return parseDto(root, StockEvent.class);
        }
        if (root.has("succeeded") || (routingKey != null && routingKey.startsWith("payment.") && !routingKey.equals("payment.requested"))) {
            return parseDto(root, PaymentResultEvent.class);
        }
        if (root.has("pointsToAward") || "order.confirmed".equals(routingKey)) {
            return parseDto(root, OrderConfirmedEvent.class);
        }
        if (root.has("simulateFailure") || root.has("cardToken") || "payment.requested".equals(routingKey)) {
            return parseDto(root, PaymentRequestedEvent.class);
        }
        if (root.has("productId") && root.has("quantity")) {
            return parseDto(root, OrderCreatedEvent.class);
        }
        throw new MessageConversionException("Cannot infer target DTO for JSON message");
    }

    private <T> T parseDto(JsonNode node, Class<T> targetClass) {
        try {
            return jsonMapper.treeToValue(node, targetClass);
        } catch (Exception ex) {
            throw new MessageConversionException("Failed to deserialize message into " + targetClass.getSimpleName(), ex);
        }
    }

    private void attachEventIdIfMissing(Object parsed, String eventId) {
        if (eventId == null || eventId.isBlank()) {
            return;
        }
        if (parsed instanceof OrderCreatedEvent e && (e.getEventId() == null || e.getEventId().isBlank())) {
            e.setEventId(eventId);
        } else if (parsed instanceof StockEvent e && (e.getEventId() == null || e.getEventId().isBlank())) {
            e.setEventId(eventId);
        } else if (parsed instanceof PaymentRequestedEvent e && (e.getEventId() == null || e.getEventId().isBlank())) {
            e.setEventId(eventId);
        } else if (parsed instanceof PaymentResultEvent e && (e.getEventId() == null || e.getEventId().isBlank())) {
            e.setEventId(eventId);
        } else if (parsed instanceof OrderConfirmedEvent e && (e.getEventId() == null || e.getEventId().isBlank())) {
            e.setEventId(eventId);
        }
    }

    private Optional<OrderEntity> resolveOrder(String orderRef) {
        if (orderRef == null || orderRef.isBlank()) {
            return Optional.empty();
        }
        Optional<OrderEntity> byCode = orderRepository.findByOrderCode(orderRef);
        if (byCode.isPresent()) {
            return byCode;
        }
        Long id = parseLongOrNull(orderRef);
        return id != null ? orderRepository.findById(id) : Optional.empty();
    }

    private Optional<UserEntity> resolveUser(String userRef) {
        if (userRef == null || userRef.isBlank()) {
            return Optional.empty();
        }
        Optional<UserEntity> byCode = userRepository.findByCode(userRef);
        if (byCode.isPresent()) {
            return byCode;
        }
        Long id = parseLongOrNull(userRef);
        return id != null ? userRepository.findById(id) : Optional.empty();
    }

    private Optional<Product> resolveProduct(String productRef) {
        if (productRef == null || productRef.isBlank()) {
            return Optional.empty();
        }
        Optional<Product> byCode = productRepository.findByCode(productRef);
        if (byCode.isPresent()) {
            return byCode;
        }
        Long id = parseLongOrNull(productRef);
        return id != null ? productRepository.findById(id) : Optional.empty();
    }

    private static String stringField(JsonNode node, String field) {
        if (node == null || !node.has(field) || node.get(field).isNull()) {
            return null;
        }
        JsonNode value = node.get(field);
        return value.isString() ? value.asString() : value.toString();
    }

    private static Integer intField(JsonNode node, String field) {
        if (node == null || !node.has(field) || node.get(field).isNull()) {
            return null;
        }
        return node.get(field).asInt();
    }

    private static Long parseLongOrNull(String value) {
        if (value == null || value.isBlank()) {
            return null;
        }
        try {
            return Long.parseLong(value);
        } catch (NumberFormatException ignored) {
            return null;
        }
    }

    private static String headerAsString(Object header) {
        return header == null ? null : header.toString();
    }
}
