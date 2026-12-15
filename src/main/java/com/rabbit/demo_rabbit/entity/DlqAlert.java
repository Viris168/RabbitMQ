package com.rabbit.demo_rabbit.entity;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import java.time.Instant;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

@Entity
@Table(name = "dlq_alerts")
@Getter
@Setter
@NoArgsConstructor
public class DlqAlert {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(nullable = false)
    private String dlqName;

    private String sourceQueue;

    @Column(nullable = false)
    private String alertType;

    private String messageId;

    private String routingKey;

    private String exceptionClass;

    @Column(columnDefinition = "TEXT")
    private String errorMessage;

    @Column(columnDefinition = "TEXT")
    private String payloadPreview;

    private Long messageCount;

    @Column(nullable = false)
    private boolean acknowledged;

    @Column(nullable = false)
    private Instant createdAt;

    private Instant acknowledgedAt;
}
