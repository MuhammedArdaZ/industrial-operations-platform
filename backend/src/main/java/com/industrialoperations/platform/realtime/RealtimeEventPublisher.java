package com.industrialoperations.platform.realtime;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.messaging.simp.SimpMessagingTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.event.TransactionPhase;
import org.springframework.transaction.event.TransactionalEventListener;

import com.industrialoperations.platform.alert.AlertEvent;
import com.industrialoperations.platform.state.MachineStateEvent;

/*
 * Relays committed domain events to STOMP subscribers. AFTER_COMMIT keeps
 * rolled-back changes away from browsers. Push is best-effort (at-most-once)
 * and must never affect the caller: Spring already runs AFTER_COMMIT listeners
 * in afterCompletion and only logs their exceptions, but the catch below keeps
 * that guarantee in our code (a BEFORE_COMMIT phase or fallbackExecution would
 * propagate) and logs with correlation fields. Clients recover missed deltas
 * from the REST snapshot.
 */
@Component
public class RealtimeEventPublisher {

    private static final String ALERT_TOPIC = "/topic/alerts";
    private static final String STATE_TOPIC = "/topic/machine-states";
    private static final Logger log = LoggerFactory.getLogger(RealtimeEventPublisher.class);

    private final SimpMessagingTemplate messagingTemplate;

    public RealtimeEventPublisher(SimpMessagingTemplate template) {
        this.messagingTemplate = template;
    }

    @TransactionalEventListener(phase = TransactionPhase.AFTER_COMMIT)
    public void on(AlertEvent event) {
        try {
            messagingTemplate.convertAndSend(ALERT_TOPIC, event);
        } catch (RuntimeException e) {
            log.warn("Realtime push failed topic={}, eventType={}, alertId={}, machineId={}, version={}",
                    ALERT_TOPIC, event.eventType(), event.alertId(), event.machineId(), event.version(), e);
        }
    }

    @TransactionalEventListener(phase = TransactionPhase.AFTER_COMMIT)
    public void on(MachineStateEvent event) {
        try {
            messagingTemplate.convertAndSend(STATE_TOPIC, event);
        } catch (RuntimeException e) {
            log.warn("Realtime push failed topic={}, machineId={}, version={}",
                    STATE_TOPIC, event.machineId(), event.version(), e);
        }
    }
}
