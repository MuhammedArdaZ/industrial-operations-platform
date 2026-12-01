package com.industrialoperations.platform.realtime;

import java.util.EnumSet;
import java.util.Set;

import javax.management.RuntimeErrorException;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.messaging.Message;
import org.springframework.messaging.MessageChannel;
import org.springframework.messaging.simp.SimpMessageType;
import org.springframework.messaging.simp.stomp.StompCommand;
import org.springframework.messaging.simp.stomp.StompHeaderAccessor;
import org.springframework.messaging.support.ChannelInterceptor;
import org.springframework.messaging.support.MessageHeaderAccessor;

public class InboundFrameGuard implements ChannelInterceptor {

    private static final Set<StompCommand> ALLOWED = EnumSet.of(
            StompCommand.STOMP,
            StompCommand.CONNECT,
            StompCommand.SUBSCRIBE,
            StompCommand.UNSUBSCRIBE,
            StompCommand.DISCONNECT);

    private static final Logger log = LoggerFactory.getLogger(InboundFrameGuard.class);

    @Override
    public Message<?> preSend(Message<?> message, MessageChannel channel) {
        StompHeaderAccessor accessor = MessageHeaderAccessor.getAccessor(message, StompHeaderAccessor.class);
        if (accessor == null) {
            log.warn("Rejected frame without STOMP headers");
            throw new ClientFrameRejectedException(message);
        }
        /*
         * Heartbeats carry no command (null), no destination and a "\n" payload;
         * the broker only refreshes the session's last-read time. They are off
         * today (CONNECTED advertises 0,0), but rejecting them would drop every
         * session at its first heartbeat once a TaskScheduler enables them.
         */
        if (accessor.getMessageType() == SimpMessageType.HEARTBEAT) {
            return message;
        }
        if (!ALLOWED.contains(accessor.getCommand())) {
            log.warn("Rejected STOMP command on sessionId={}, command={}", accessor.getSessionId(),
                    accessor.getCommand());
            throw new ClientFrameRejectedException(message);
        }

        return message;
    }
}
