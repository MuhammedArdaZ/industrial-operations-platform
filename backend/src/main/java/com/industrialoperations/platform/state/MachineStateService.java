package com.industrialoperations.platform.state;

import java.util.List;
import java.util.Optional;
import java.util.UUID;

import org.springframework.context.ApplicationEventPublisher;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class MachineStateService {

    private final MachineLatestStateRepository machineLatestStateRepository;
    private final ApplicationEventPublisher publisher;

    public MachineStateService(MachineLatestStateRepository machineLatestStateRepository,
            ApplicationEventPublisher publisher) {
        this.machineLatestStateRepository = machineLatestStateRepository;
        this.publisher = publisher;
    }

    @Transactional
    public MachineLatestState updateLatestState(LatestStateUpdate update) {

        Optional<MachineLatestState> existing = machineLatestStateRepository.findById(update.machineId());
        MachineLatestState state;

        if (existing.isPresent()) {
            state = existing.get();

            if (!update.occurredAt().isAfter(state.getOccurredAt())) {
                return state;
            }
            state.update(update.telemetryId(), update.eventId(), update.sourceMessageId(),
                    update.sensorId(), update.occurredAt(), update.receivedAt(), update.measurements());
                    
        } else {
            state = new MachineLatestState(update.machineId(), update.telemetryId(),
                    update.eventId(), update.sourceMessageId(), update.sensorId(), update.occurredAt(),
                    update.receivedAt(), update.measurements());
        }
        MachineLatestState saved = machineLatestStateRepository.saveAndFlush(state);
        publisher.publishEvent(MachineStateEvent.from(saved));
        return saved;

    }

    @Transactional(readOnly = true)
    public MachineLatestState getLatestState(UUID machineId) {
        return machineLatestStateRepository.findById(machineId)
                .orElseThrow(() -> new MachineStateNotFoundException(
                        "No telemetry-derived state found for machine: " + machineId));
    }

    @Transactional(readOnly = true)
    public List<MachineLatestState> getAllLatestStates() {
        return machineLatestStateRepository.findAllByOrderByMachineIdAsc();
    }
}
