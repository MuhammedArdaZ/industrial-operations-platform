package com.industrialoperations.platform.realtime;

import static org.assertj.core.api.Assertions.assertThatCode;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

import org.junit.jupiter.api.Test;
import org.springframework.messaging.MessageDeliveryException;
import org.springframework.messaging.simp.SimpMessagingTemplate;

import com.industrialoperations.platform.alert.AlertEvent;
import com.industrialoperations.platform.alert.AlertEventType;
import com.industrialoperations.platform.alert.AlertRuleType;
import com.industrialoperations.platform.alert.AlertSeverity;
import com.industrialoperations.platform.alert.AlertStatus;
import com.industrialoperations.platform.state.MachineStateEvent;

/**
 * Unit tests for {@link RealtimeEventPublisher}. The AFTER_COMMIT wiring is covered by
 * {@link RealtimeEventPublisherIntegrationTest}.
 *
 * <p>Topics are written as literals on purpose: they are the contract with the frontend, so
 * renaming the constant in production code must break a test.
 */
class RealtimeEventPublisherTest {

    private static final Instant T0 = Instant.parse("2026-12-02T12:00:00Z");

    private final SimpMessagingTemplate messagingTemplate = mock(SimpMessagingTemplate.class);
    private final RealtimeEventPublisher publisher = new RealtimeEventPublisher(messagingTemplate);

    // Verifying destination and payload together catches the single-argument
    // convertAndSend(Object payload) overload, which compiles but sends the
    // topic string as the payload to a default destination that is not set.
    @Test
    void shouldSendAlertEventToAlertTopic() {
        AlertEvent event = alertEvent();

        publisher.on(event);

        verify(messagingTemplate).convertAndSend("/topic/alerts", event);
    }

    @Test
    void shouldSendMachineStateEventToMachineStateTopic() {
        MachineStateEvent event = machineStateEvent();

        publisher.on(event);

        verify(messagingTemplate).convertAndSend("/topic/machine-states", event);
    }

    @Test
    void shouldNotPropagateBrokerFailureFromAlertPush() {
        doThrow(new MessageDeliveryException("Simulated broker failure"))
                .when(messagingTemplate).convertAndSend(anyString(), any(Object.class));

        assertThatCode(() -> publisher.on(alertEvent())).doesNotThrowAnyException();
    }

    // IllegalStateException is not a MessagingException: catching only
    // MessagingException would let API misuse escape the listener.
    @Test
    void shouldNotPropagateNonMessagingFailureFromMachineStatePush() {
        doThrow(new IllegalStateException("Simulated misuse"))
                .when(messagingTemplate).convertAndSend(anyString(), any(Object.class));

        assertThatCode(() -> publisher.on(machineStateEvent())).doesNotThrowAnyException();
    }

    private static AlertEvent alertEvent() {
        return new AlertEvent(
                AlertEventType.ACKNOWLEDGED,
                UUID.randomUUID(),
                UUID.randomUUID(),
                "sensor-01",
                AlertRuleType.HIGH_TEMPERATURE,
                AlertSeverity.CRITICAL,
                AlertStatus.ACKNOWLEDGED,
                new BigDecimal("95.0"),
                new BigDecimal("90.0"),
                T0,
                T0.plusSeconds(30),
                null,
                1L);
    }

    private static MachineStateEvent machineStateEvent() {
        return new MachineStateEvent(
                UUID.randomUUID(),
                "sensor-01",
                T0,
                T0.plusMillis(150),
                new BigDecimal("70.00"),
                new BigDecimal("0.020"),
                0L);
    }
}
