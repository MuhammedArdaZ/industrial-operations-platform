package com.industrialoperations.platform.realtime;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.messaging.MessageDeliveryException;
import org.springframework.messaging.simp.SimpMessagingTemplate;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.transaction.support.TransactionTemplate;

import com.industrialoperations.platform.AbstractIntegrationTest;
import com.industrialoperations.platform.alert.Alert;
import com.industrialoperations.platform.alert.AlertEvent;
import com.industrialoperations.platform.alert.AlertEventType;
import com.industrialoperations.platform.alert.AlertRepository;
import com.industrialoperations.platform.alert.AlertRuleType;
import com.industrialoperations.platform.alert.AlertService;
import com.industrialoperations.platform.alert.AlertStatus;
import com.industrialoperations.platform.common.Measurements;
import com.industrialoperations.platform.machine.Machine;
import com.industrialoperations.platform.machine.MachineRepository;
import com.industrialoperations.platform.sensor.Sensor;
import com.industrialoperations.platform.sensor.SensorRepository;
import com.industrialoperations.platform.state.MachineLatestStateRepository;
import com.industrialoperations.platform.state.MachineStateEvent;
import com.industrialoperations.platform.telemetry.RecordTelemetryCommand;
import com.industrialoperations.platform.telemetry.TelemetryRepository;
import com.industrialoperations.platform.telemetry.TelemetryService;

/**
 * Verifies the AFTER_COMMIT contract of {@link RealtimeEventPublisher} against real transactions:
 * a committed event is pushed, a rolled-back one never is, and a failed push never undoes or hides
 * a committed change from the caller.
 *
 * <p>The broker template is mocked, not the publisher, so the production listener and its
 * annotation run unchanged: switching it to a plain {@code @EventListener} fails the rollback test.
 */
class RealtimeEventPublisherIntegrationTest extends AbstractIntegrationTest {

    private static final String ALERT_TOPIC = "/topic/alerts";
    private static final String STATE_TOPIC = "/topic/machine-states";
    private static final BigDecimal BREACHING_TEMPERATURE = new BigDecimal("95.0");
    private static final BigDecimal NORMAL_TEMPERATURE = new BigDecimal("70.0");
    private static final BigDecimal NORMAL_VIBRATION = new BigDecimal("0.10");

    @MockitoBean
    private SimpMessagingTemplate messagingTemplate;

    @Autowired
    private AlertService alertService;

    @Autowired
    private TelemetryService telemetryService;

    @Autowired
    private AlertRepository alertRepository;

    @Autowired
    private MachineRepository machineRepository;

    @Autowired
    private SensorRepository sensorRepository;

    @Autowired
    private MachineLatestStateRepository machineLatestStateRepository;

    @Autowired
    private TelemetryRepository telemetryRepository;

    @Autowired
    private TransactionTemplate transactionTemplate;

    private Machine machine;
    private Sensor sensor;

    @BeforeEach
    void setUp() {
        cleanUp();
        machine = machineRepository.save(new Machine("Press-01", "REF-REALTIME-01"));
        sensor = sensorRepository.save(new Sensor("sensor-realtime-01", machine.getId(), "Press Sensor", "MULTI"));
    }

    @AfterEach
    void tearDown() {
        cleanUp();
    }

    // The PostgreSQL container is shared across test classes, so delete in foreign-key order,
    // including tables this test never writes to but other tests may have left rows in.
    private void cleanUp() {
        alertRepository.deleteAll();
        machineLatestStateRepository.deleteAll();
        telemetryRepository.deleteAll();
        sensorRepository.deleteAll();
        machineRepository.deleteAll();
    }

    @Test
    @DisplayName("Should push the CREATED alert event to the alert topic after the transaction commits")
    void shouldPushCreatedAlertEventAfterCommit() {
        breachTemperature(BREACHING_TEMPERATURE);

        // AFTER_COMMIT listeners run synchronously on the committing thread, so no waiting is needed.
        ArgumentCaptor<AlertEvent> captor = ArgumentCaptor.forClass(AlertEvent.class);
        verify(messagingTemplate).convertAndSend(eq(ALERT_TOPIC), captor.capture());

        AlertEvent event = captor.getValue();
        assertThat(event.eventType()).isEqualTo(AlertEventType.CREATED);
        assertThat(event.machineId()).isEqualTo(machine.getId());
        assertThat(event.ruleType()).isEqualTo(AlertRuleType.HIGH_TEMPERATURE);
        assertThat(event.status()).isEqualTo(AlertStatus.ACTIVE);
        assertThat(event.currentValue()).isEqualByComparingTo(BREACHING_TEMPERATURE);
    }

    @Test
    @DisplayName("Should push the committed version on the UPDATED event of a continuing breach")
    void shouldPushCommittedVersionOnUpdatedEvent() {
        breachTemperature(BREACHING_TEMPERATURE);
        breachTemperature(new BigDecimal("96.0"));

        ArgumentCaptor<AlertEvent> captor = ArgumentCaptor.forClass(AlertEvent.class);
        verify(messagingTemplate, times(2)).convertAndSend(eq(ALERT_TOPIC), captor.capture());

        AlertEvent event = captor.getAllValues().get(1);
        assertThat(event.eventType()).isEqualTo(AlertEventType.UPDATED);
        assertThat(event.currentValue()).isEqualByComparingTo("96.0");

        Long dbVersion = alertRepository.findById(event.alertId()).orElseThrow().getVersion();
        assertThat(event.version()).isEqualTo(dbVersion).isEqualTo(1L);
    }

    @Test
    @DisplayName("Should not push anything when the surrounding transaction rolls back")
    void shouldNotPushWhenTransactionRollsBack() {
        // Simulates the consumer boundary: alert evaluation joins an outer transaction, and a later
        // step in that same transaction fails (e.g. an optimistic-lock conflict on the projection).
        assertThatThrownBy(() -> transactionTemplate.executeWithoutResult(status -> {
            breachTemperature(BREACHING_TEMPERATURE);
            throw new IllegalStateException("Simulated failure after alert evaluation");
        })).isInstanceOf(IllegalStateException.class);

        assertThat(alertRepository.findAll()).isEmpty();
        verify(messagingTemplate, never()).convertAndSend(eq(ALERT_TOPIC), any(Object.class));
    }

    @Test
    @DisplayName("Should return the acknowledged alert and keep it committed when the push fails")
    void shouldAcknowledgeAlertEvenWhenPushFails() {
        breachTemperature(BREACHING_TEMPERATURE);
        UUID alertId = alertRepository.findAll().get(0).getId();

        doThrow(new MessageDeliveryException("Simulated broker failure"))
                .when(messagingTemplate).convertAndSend(eq(ALERT_TOPIC), any(Object.class));

        // Contract test: a failed push must never reach the committer (TransactionTemplate.execute
        // inside acknowledgeAlert), or the controller would answer 500 for a committed change.
        // Spring runs AFTER_COMMIT listeners in afterCompletion and logs their exceptions, and the
        // listener's own catch is a second layer, so this test stays green if either one holds.
        Alert acknowledged = alertService.acknowledgeAlert(alertId);

        assertThat(acknowledged.getStatus()).isEqualTo(AlertStatus.ACKNOWLEDGED);
        assertThat(alertRepository.findById(alertId).orElseThrow().getStatus())
                .isEqualTo(AlertStatus.ACKNOWLEDGED);

        // Proves the push was actually attempted and failed, so the catch block was exercised.
        ArgumentCaptor<AlertEvent> captor = ArgumentCaptor.forClass(AlertEvent.class);
        verify(messagingTemplate, times(2)).convertAndSend(eq(ALERT_TOPIC), captor.capture());
        assertThat(captor.getValue().eventType()).isEqualTo(AlertEventType.ACKNOWLEDGED);
    }

    @Test
    @DisplayName("Should push the committed machine state to the machine-state topic")
    void shouldPushCommittedMachineStateEvent() {
        telemetryService.recordTelemetry(new RecordTelemetryCommand(
                UUID.randomUUID(),
                "msg-" + UUID.randomUUID(),
                sensor.getSensorId(),
                machine.getId(),
                Instant.now(),
                Instant.now(),
                new Measurements(NORMAL_TEMPERATURE, NORMAL_VIBRATION)));

        ArgumentCaptor<MachineStateEvent> captor = ArgumentCaptor.forClass(MachineStateEvent.class);
        verify(messagingTemplate).convertAndSend(eq(STATE_TOPIC), captor.capture());

        MachineStateEvent event = captor.getValue();
        assertThat(event.machineId()).isEqualTo(machine.getId());
        assertThat(event.temperature()).isEqualByComparingTo(NORMAL_TEMPERATURE);
        assertThat(event.version())
                .isEqualTo(machineLatestStateRepository.findById(machine.getId()).orElseThrow().getVersion());
    }

    private void breachTemperature(BigDecimal temperature) {
        alertService.evaluateTelemetry(
                machine.getId(), sensor.getSensorId(), Instant.now(), temperature, NORMAL_VIBRATION);
    }
}
