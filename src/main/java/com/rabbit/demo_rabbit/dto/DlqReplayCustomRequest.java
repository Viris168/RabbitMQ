package com.rabbit.demo_rabbit.dto;

import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

@Getter
@Setter
@NoArgsConstructor
public class DlqReplayCustomRequest {
    private String payload;
    private String contentType;
    private String targetQueue;
    private String targetExchange;
    private String targetRoutingKey;
}
