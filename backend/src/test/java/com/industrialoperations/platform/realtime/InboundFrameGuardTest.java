package com.industrialoperations.platform.realtime;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;

import java.nio.charset.StandardCharsets;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.springframework.messaging.Message;
import org.springframework.messaging.MessageChannel;
import org.springframework.messaging.simp.stomp.StompCommand;
import org.springframework.messaging.simp.stomp.StompHeaderAccessor;
import org.springframework.messaging.support.GenericMessage;
import org.springframework.messaging.support.MessageBuilder;

/**
 * Unit tests for the decision logic of {@link InboundFrameGuard}. Whether the guard is actually
 * registered on the clientInboundChannel is covered by {@link RealtimeWebSocketIntegrationTest}.
 */
class InboundFrameGuardTest {

    private final InboundFrameGuard guard = new InboundFrameGuard();
    private final MessageChannel channel = mock(MessageChannel.class);

    @ParameterizedTest
    @EnumSource(value = StompCommand.class, names = { "STOMP", "CONNECT", "SUBSCRIBE", "UNSUBSCRIBE", "DISCONNECT" })
    void shouldPassAllowedCommandsUnchanged(StompCommand command) {
        Message<byte[]> frame = frame(StompHeaderAccessor.create(command), "");

        assertThat(guard.preSend(frame, channel)).isSameAs(frame);
    }

    // EXCLUDE mode also covers server-only commands (MESSAGE, ERROR, ...) and any command
    // added to StompCommand later: everything outside the allowlist is rejected.
    @ParameterizedTest
    @EnumSource(value = StompCommand.class, mode = EnumSource.Mode.EXCLUDE,
            names = { "STOMP", "CONNECT", "SUBSCRIBE", "UNSUBSCRIBE", "DISCONNECT" })
    void shouldRejectCommandsOutsideTheAllowlist(StompCommand command) {
        Message<byte[]> frame = frame(StompHeaderAccessor.create(command), "{\"version\":999999}");

        assertThatThrownBy(() -> guard.preSend(frame, channel))
                .isInstanceOf(ClientFrameRejectedException.class)
                .hasMessage("Client frame not permitted.");
    }

    @Test
    void shouldPassHeartbeatEvenThoughItHasNoCommand() {
        StompHeaderAccessor heartbeat = StompHeaderAccessor.createForHeartbeat();
        assertThat(heartbeat.getCommand()).isNull();

        Message<byte[]> frame = frame(heartbeat, "\n");

        assertThat(guard.preSend(frame, channel)).isSameAs(frame);
    }

    @Test
    void shouldRejectMessageWithoutStompHeaderAccessor() {
        // GenericMessage carries immutable MessageHeaders, so getAccessor(...) returns null.
        Message<byte[]> frame = new GenericMessage<>(new byte[0]);

        assertThatThrownBy(() -> guard.preSend(frame, channel))
                .isInstanceOf(ClientFrameRejectedException.class)
                .hasMessage("Client frame not permitted.");
    }

    /*
     * createMessage(payload, accessor.getMessageHeaders()) keeps the accessor attached to the
     * headers, as StompDecoder does for real frames. MessageBuilder.withPayload(..).build() would
     * copy the headers and detach it, sending every test down the null-accessor branch.
     */
    private static Message<byte[]> frame(StompHeaderAccessor accessor, String payload) {
        accessor.setSessionId("session-1");
        return MessageBuilder.createMessage(payload.getBytes(StandardCharsets.UTF_8), accessor.getMessageHeaders());
    }
}
