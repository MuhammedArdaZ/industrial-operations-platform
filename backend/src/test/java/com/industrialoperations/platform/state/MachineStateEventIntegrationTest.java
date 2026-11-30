package com.industrialoperations.platform.state;

import static org.assertj.core.api.Assertions.assertThat;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.test.context.event.ApplicationEvents;
import org.springframework.test.context.event.RecordApplicationEvents;

import com.industrialoperations.platform.AbstractIntegrationTest;
import com.industrialoperations.platform.common.Measurements;
import com.industrialoperations.platform.machine.Machine;
import com.industrialoperations.platform.machine.MachineRepository;
import com.industrialoperations.platform.sensor.Sensor;
import com.industrialoperations.platform.sensor.SensorRepository;
import com.industrialoperations.platform.telemetry.RecordTelemetryCommand;
import com.industrialoperations.platform.telemetry.TelemetryService;

/*
 * Runs the real telemetry path against PostgreSQL so Hibernate, not a mock,
 * bumps @Version. That is the only way to catch an event that carries the
 * pre-flush version (the save-instead-of-saveAndFlush bug).
 */
@RecordApplicationEvents
class MachineStateEventIntegrationTest extends AbstractIntegrationTest {

    private static final Instant T0 = Instant.parse("2026-11-29T12:00:00Z");

    @Autowired
    private ApplicationEvents applicationEvents;

    @Autowired
    private MachineRepository machineRepository;

    @Autowired
    private SensorRepository sensorRepository;

    @Autowired
    private MachineLatestStateRepository machineLatestStateRepository;

    @Autowired
    private TelemetryService telemetryService;

    @Test
    void shouldPublishEventsCarryingTheCommittedVersion() {
        Sensor sensor = createMachineWithSensor();
        UUID machineId = sensor.getMachineId();

        recordTelemetry(sensor, T0, "70.00");

        List<MachineStateEvent> afterCreate = eventsFor(machineId);
        assertThat(afterCreate).hasSize(1);
        assertThat(afterCreate.get(0).version()).isZero().isEqualTo(committedVersion(machineId));

        recordTelemetry(sensor, T0.plusSeconds(60), "75.00");

        List<MachineStateEvent> afterUpdate = eventsFor(machineId);
        assertThat(afterUpdate).hasSize(2);
        MachineStateEvent updated = afterUpdate.get(1);
        assertThat(updated.temperature()).isEqualByComparingTo("75.00");
        assertThat(updated.occurredAt()).isEqualTo(T0.plusSeconds(60));
        assertThat(updated.version()).isEqualTo(1L).isEqualTo(committedVersion(machineId));
    }

    @Test
    void shouldNotPublishEventForOlderObservation() {
        Sensor sensor = createMachineWithSensor();
        UUID machineId = sensor.getMachineId();

        recordTelemetry(sensor, T0, "70.00");
        recordTelemetry(sensor, T0.minusSeconds(60), "50.00");

        assertThat(eventsFor(machineId)).hasSize(1);
        assertThat(committedVersion(machineId)).isZero();
    }

    /*
     * ApplicationEvents unwraps PayloadApplicationEvent, so stream(type) finds
     * records published via publishEvent(Object). If the service published the
     * entity instead of the record, this would return an empty list.
     */
    private List<MachineStateEvent> eventsFor(UUID machineId) {
        return applicationEvents.stream(MachineStateEvent.class)
                .filter(event -> event.machineId().equals(machineId))
                .toList();
    }

    private Long committedVersion(UUID machineId) {
        return machineLatestStateRepository.findById(machineId).orElseThrow().getVersion();
    }

    private Sensor createMachineWithSensor() {
        String suffix = UUID.randomUUID().toString().substring(0, 8);
        Machine machine = machineRepository.save(new Machine("event-machine-" + suffix, "ref-" + suffix));
        return sensorRepository.save(new Sensor("event-sensor-" + suffix, machine.getId(), "Temperature Sensor",
                "TEMPERATURE"));
    }

    private void recordTelemetry(Sensor sensor, Instant occurredAt, String temperature) {
        telemetryService.recordTelemetry(new RecordTelemetryCommand(
                UUID.randomUUID(),
                "msg-" + UUID.randomUUID(),
                sensor.getSensorId(),
                sensor.getMachineId(),
                occurredAt,
                Instant.now(),
                new Measurements(new BigDecimal(temperature), new BigDecimal("0.020"))));
    }
}
