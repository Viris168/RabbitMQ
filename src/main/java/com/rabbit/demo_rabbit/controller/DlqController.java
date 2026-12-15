package com.rabbit.demo_rabbit.controller;

import com.rabbit.demo_rabbit.dto.DlqMessageDto;
import com.rabbit.demo_rabbit.dto.DlqReplayCustomRequest;
import com.rabbit.demo_rabbit.dto.DlqReplayResponse;
import com.rabbit.demo_rabbit.dto.DlqSummaryDto;
import com.rabbit.demo_rabbit.entity.DlqAlert;
import com.rabbit.demo_rabbit.service.DlqAlertService;
import com.rabbit.demo_rabbit.service.DlqService;
import java.util.List;
import java.util.Map;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/v1/dlq")
public class DlqController {

    private final DlqService dlqService;
    private final DlqAlertService dlqAlertService;

    public DlqController(DlqService dlqService, DlqAlertService dlqAlertService) {
        this.dlqService = dlqService;
        this.dlqAlertService = dlqAlertService;
    }

    @GetMapping
    public List<DlqSummaryDto> listDlqs() {
        return dlqService.listQueues();
    }

    @GetMapping("/{dlqName}/messages")
    public List<DlqMessageDto> inspectMessages(
            @PathVariable String dlqName,
            @RequestParam(name = "limit", defaultValue = "20") int limit) {
        return dlqService.inspectMessages(dlqName, limit);
    }

    @PostMapping("/{dlqName}/replay")
    public DlqReplayResponse replayMessages(
            @PathVariable String dlqName,
            @RequestParam(name = "limit", defaultValue = "10") int limit,
            @RequestParam(name = "useOriginalExchange", defaultValue = "false") boolean useOriginalExchange) {
        return dlqService.replayMessages(dlqName, limit, useOriginalExchange);
    }

    @PostMapping("/{dlqName}/replay-fixed")
    public DlqReplayResponse replayOneWithFixedPayload(
            @PathVariable String dlqName,
            @RequestBody DlqReplayCustomRequest request) {
        return dlqService.replayOneWithFixedPayload(dlqName, request);
    }

    @DeleteMapping("/{dlqName}/messages")
    public Map<String, Object> purgeDlq(@PathVariable String dlqName) {
        long purgedCount = dlqService.purgeDlq(dlqName);
        return Map.of("dlqName", dlqName, "purgedCount", purgedCount);
    }

    @GetMapping("/alerts")
    public List<DlqAlert> getAlerts(
            @RequestParam(name = "unacknowledgedOnly", defaultValue = "false") boolean unacknowledgedOnly,
            @RequestParam(name = "dlqName", required = false) String dlqName) {
        return dlqAlertService.getAlerts(unacknowledgedOnly, dlqName);
    }

    @PostMapping("/alerts/{id}/ack")
    public DlqAlert acknowledgeAlert(@PathVariable Long id) {
        return dlqAlertService.acknowledgeAlert(id);
    }

    @PostMapping("/alerts/ack-all")
    public Map<String, Integer> acknowledgeAllAlerts() {
        return Map.of("acknowledgedCount", dlqAlertService.acknowledgeAll());
    }
}
