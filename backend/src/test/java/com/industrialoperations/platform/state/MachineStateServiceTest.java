package com.industrialoperations.platform.state;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Captor;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.mockito.stubbing.Answer;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.test.util.ReflectionTestUtils;

import com.industrialoperations.platform.common.Measurements;

@ExtendWith(MockitoExtension.class)
class MachineStateServiceTest {

    private static final UUID MACHINE_ID = UUID.fromString("33333333-3333-3333-3333-333333333333");
    private static final Instant EXISTING_OCCURRED_AT = Instant.parse("2026-09-16T12:00:00Z");

    @Mock
    private MachineLatestStateRepository machineLatestStateRepository;

    @Mock
    private ApplicationEventPublisher publisher;

    @InjectMocks
    private MachineStateService machineStateService;

    @Captor
    private ArgumentCaptor<MachineStateEvent> eventCaptor;

    @Test
    void shouldCreateStateAndPublishEventWhenNoneExists() {
        when(machineLatestStateRepository.findById(MACHINE_ID)).thenReturn(Optional.empty());
        when(machineLatestStateRepository.saveAndFlush(any(MachineLatestState.class)))
                .thenAnswer(flushAndSetVersion(0L));

        MachineLatestState result = machineStateService.updateLatestState(
                update(EXISTING_OCCURRED_AT, new BigDecimal("70.00")));

        assertThat(result.getMachineId()).isEqualTo(MACHINE_ID);
        assertThat(result.getOccurredAt()).isEqualTo(EXISTING_OCCURRED_AT);
        assertThat(result.getTemperature()).isEqualByComparingTo("70.00");

        verify(publisher).publishEvent(eventCaptor.capture());
        MachineStateEvent event = eventCaptor.getValue();
        assertThat(event.machineId()).isEqualTo(MACHINE_ID);
        assertThat(event.occurredAt()).isEqualTo(EXISTING_OCCURRED_AT);
        assertThat(event.temperature()).isEqualByComparingTo("70.00");
        assertThat(event.version()).isZero();
    }

    @Test
    void shouldApplyUpdateAndPublishEventWithFlushedVersionWhenObservationIsNewer() {
        MachineLatestState existing = existingState(7L);
        Instant newer = EXISTING_OCCURRED_AT.plusSeconds(60);
        when(machineLatestStateRepository.findById(MACHINE_ID)).thenReturn(Optional.of(existing));
        when(machineLatestStateRepository.saveAndFlush(existing)).thenAnswer(flushAndSetVersion(8L));

        MachineLatestState result = machineStateService.updateLatestState(
                update(newer, new BigDecimal("91.00")));

        assertThat(result.getOccurredAt()).isEqualTo(newer);
        assertThat(result.getTemperature()).isEqualByComparingTo("91.00");

        verify(publisher).publishEvent(eventCaptor.capture());
        MachineStateEvent event = eventCaptor.getValue();
        assertThat(event.occurredAt()).isEqualTo(newer);
        assertThat(event.temperature()).isEqualByComparingTo("91.00");
        // 7 would mean the event was built before the flush (the off-by-one bug).
        assertThat(event.version()).isEqualTo(8L);
    }

    @Test
    void shouldIgnoreUpdateWhenObservationIsOlder() {
        MachineLatestState existing = existingState(7L);
        when(machineLatestStateRepository.findById(MACHINE_ID)).thenReturn(Optional.of(existing));

        MachineLatestState result = machineStateService.updateLatestState(
                update(EXISTING_OCCURRED_AT.minusSeconds(60), new BigDecimal("50.00")));

        assertThat(result.getOccurredAt()).isEqualTo(EXISTING_OCCURRED_AT);
        assertThat(result.getTemperature()).isEqualByComparingTo("68.40");
        assertReadOnlyAndNothingPublished();
    }

    @Test
    void shouldIgnoreUpdateWhenObservationTimeIsEqual() {
        MachineLatestState existing = existingState(7L);
        when(machineLatestStateRepository.findById(MACHINE_ID)).thenReturn(Optional.of(existing));

        MachineLatestState result = machineStateService.updateLatestState(
                update(EXISTING_OCCURRED_AT, new BigDecimal("50.00")));

        assertThat(result.getTemperature()).isEqualByComparingTo("68.40");
        assertReadOnlyAndNothingPublished();
    }

    /*
     * An ignored observation must only read: no save, no saveAndFlush, no
     * delete, and no event. Verifying "no other repository call" is stronger
     * than listing the forbidden write methods one by one.
     */
    private void assertReadOnlyAndNothingPublished() {
        verify(machineLatestStateRepository).findById(MACHINE_ID);
        verifyNoMoreInteractions(machineLatestStateRepository);
        verifyNoInteractions(publisher);
    }

    /*
     * A mock repository does not talk to Hibernate, so nothing bumps @Version.
     * This answer stands in for the flush: it writes the version Hibernate
     * would have written and returns the same instance.
     */
    private static Answer<MachineLatestState> flushAndSetVersion(long flushedVersion) {
        return invocation -> {
            MachineLatestState state = invocation.getArgument(0);
            ReflectionTestUtils.setField(state, "version", flushedVersion);
            return state;
        };
    }

    private MachineLatestState existingState(long version) {
        MachineLatestState state = new MachineLatestState(
                MACHINE_ID,
                UUID.randomUUID(),
                UUID.randomUUID(),
                "msg-existing",
                "sensor-1",
                EXISTING_OCCURRED_AT,
                EXISTING_OCCURRED_AT.plusSeconds(1),
                new Measurements(new BigDecimal("68.40"), new BigDecimal("0.021")));
        ReflectionTestUtils.setField(state, "version", version);
        return state;
    }

    private LatestStateUpdate update(Instant occurredAt, BigDecimal temperature) {
        return new LatestStateUpdate(
                MACHINE_ID,
                UUID.randomUUID(),
                UUID.randomUUID(),
                "msg-incoming",
                "sensor-1",
                occurredAt,
                occurredAt.plusSeconds(1),
                new Measurements(temperature, new BigDecimal("0.030")));
    }
}
