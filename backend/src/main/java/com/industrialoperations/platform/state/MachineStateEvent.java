package com.industrialoperations.platform.state;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

public record MachineStateEvent(UUID machineId, String sensorId, Instant occurredAt, Instant receivedAt,
        BigDecimal temperature, BigDecimal vibration, Long version) {

    public static MachineStateEvent from(MachineLatestState machineLatestState) {
        return new MachineStateEvent(
                machineLatestState.getMachineId(),
                machineLatestState.getSensorId(),
                machineLatestState.getOccurredAt(),
                machineLatestState.getReceivedAt(),
                machineLatestState.getTemperature(),
                machineLatestState.getVibration(),
                machineLatestState.getVersion());
    }

}
