package com.industrialoperations.platform.state;

import static org.assertj.core.api.Assertions.assertThat;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.Comparator;
import java.util.List;
import java.util.UUID;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;

import com.industrialoperations.platform.AbstractIntegrationTest;
import com.industrialoperations.platform.common.Measurements;
import com.industrialoperations.platform.machine.Machine;
import com.industrialoperations.platform.machine.MachineRepository;
import com.industrialoperations.platform.sensor.Sensor;
import com.industrialoperations.platform.sensor.SensorRepository;
import com.industrialoperations.platform.telemetry.RecordTelemetryCommand;
import com.industrialoperations.platform.telemetry.TelemetryService;

class MachineStateSnapshotIntegrationTest extends AbstractIntegrationTest {

    /*
     * PostgreSQL compares UUIDs as unsigned bytes, which matches lexicographic
     * order of the lowercase hex string. java.util.UUID#compareTo compares
     * signed longs and would disagree for UUIDs whose first hex digit is >= 8.
     */
    private static final Comparator<UUID> POSTGRES_UUID_ORDER = Comparator.comparing(UUID::toString);

    @Autowired
    private MachineRepository machineRepository;

    @Autowired
    private SensorRepository sensorRepository;

    @Autowired
    private TelemetryService telemetryService;

    @Autowired
    private MachineStateService machineStateService;

    @Test
    void shouldReturnAllLatestStatesSortedByMachineId() {
        UUID first = createMachineWithTelemetry(Instant.parse("2026-11-29T10:00:00Z"));
        UUID second = createMachineWithTelemetry(Instant.parse("2026-11-29T10:00:00Z"));
        UUID third = createMachineWithTelemetry(Instant.parse("2026-11-29T10:00:00Z"));

        // Update the first machine's row: PostgreSQL MVCC writes a new tuple,
        // so physical (heap) order no longer matches insertion order.
        recordTelemetry(first, Instant.parse("2026-11-29T10:01:00Z"));

        List<MachineLatestState> states = machineStateService.getAllLatestStates();
        List<UUID> machineIds = states.stream().map(MachineLatestState::getMachineId).toList();

        // Other integration tests share this database, so assert on order and
        // membership rather than on the exact list.
        assertThat(machineIds).isSortedAccordingTo(POSTGRES_UUID_ORDER);
        assertThat(machineIds).contains(first, second, third);
    }

    @Test
    void shouldExposeCommittedVersionInSnapshot() {
        UUID machineId = createMachineWithTelemetry(Instant.parse("2026-11-29T11:00:00Z"));
        recordTelemetry(machineId, Instant.parse("2026-11-29T11:01:00Z"));

        MachineLatestState state = machineStateService.getAllLatestStates().stream()
                .filter(s -> s.getMachineId().equals(machineId))
                .findFirst()
                .orElseThrow();

        assertThat(MachineLatestStateResponse.from(state).version()).isEqualTo(1L);
    }

    private UUID createMachineWithTelemetry(Instant occurredAt) {
        String suffix = UUID.randomUUID().toString().substring(0, 8);
        Machine machine = machineRepository.save(new Machine("snapshot-machine-" + suffix, "ref-" + suffix));
        sensorRepository.save(new Sensor("snapshot-sensor-" + suffix, machine.getId(), "Temperature Sensor",
                "TEMPERATURE"));
        recordTelemetry(machine.getId(), occurredAt);
        return machine.getId();
    }

    private void recordTelemetry(UUID machineId, Instant occurredAt) {
        Sensor sensor = sensorRepository.findAll().stream()
                .filter(s -> s.getMachineId().equals(machineId))
                .findFirst()
                .orElseThrow();

        telemetryService.recordTelemetry(new RecordTelemetryCommand(
                UUID.randomUUID(),
                "msg-" + UUID.randomUUID(),
                sensor.getSensorId(),
                machineId,
                occurredAt,
                Instant.now(),
                new Measurements(new BigDecimal("70.00"), new BigDecimal("0.020"))));
    }
}
