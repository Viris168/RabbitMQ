package com.rabbit.demo_rabbit.service;

import com.rabbit.demo_rabbit.dto.DlqSummaryDto;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/**
 * Periodically checks Dead Letter Queue depths and raises alerts when messages land there.
 */
@Component
public class DlqMonitorJob {

    private final DlqService dlqService;
    private final DlqAlertService dlqAlertService;
    private final ConcurrentMap<String, Long> lastObservedCounts = new ConcurrentHashMap<>();

    public DlqMonitorJob(DlqService dlqService, DlqAlertService dlqAlertService) {
        this.dlqService = dlqService;
        this.dlqAlertService = dlqAlertService;
    }

    @Scheduled(fixedDelayString = "${app.dlq.monitor-interval-ms:5000}")
    public void checkDeadLetterQueues() {
        List<DlqSummaryDto> summaries = dlqService.listQueues();
        for (DlqSummaryDto summary : summaries) {
            long count = summary.messageCount();
            if (count <= 0) {
                lastObservedCounts.remove(summary.dlqName());
                continue;
            }
            Long previous = lastObservedCounts.put(summary.dlqName(), count);
            if (previous == null || count > previous) {
                dlqAlertService.recordQueueDepthAlert(summary.dlqName(), summary.sourceQueue(), count);
            }
        }
    }
}
