package com.industrialoperations.platform.realtime;

import java.time.Duration;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Configuration;
import org.springframework.messaging.simp.config.ChannelRegistration;
import org.springframework.messaging.simp.config.MessageBrokerRegistry;
import org.springframework.util.unit.DataSize;
import org.springframework.web.socket.config.annotation.EnableWebSocketMessageBroker;
import org.springframework.web.socket.config.annotation.StompEndpointRegistry;
import org.springframework.web.socket.config.annotation.WebSocketMessageBrokerConfigurer;
import org.springframework.web.socket.config.annotation.WebSocketTransportRegistration;

@Configuration
@EnableWebSocketMessageBroker
public class WebSocketConfig implements WebSocketMessageBrokerConfigurer {

    private final String[] allowedOrigins;
    private final Duration sendTimeLimit;
    private final DataSize sendBufferSizeLimit;

    public WebSocketConfig(@Value("${platform.realtime.allowed-origins}") String[] allowedOrigins,
            @Value("${platform.realtime.send-time-limit}") Duration sendTimeLimit,
            @Value("${platform.realtime.send-buffer-size-limit}") DataSize sendBufferSizeLimit) {
        this.allowedOrigins = allowedOrigins;
        this.sendTimeLimit = sendTimeLimit;
        this.sendBufferSizeLimit = sendBufferSizeLimit;
    }

    /*
     * Plain WebSocket, no SockJS fallback: the bundled frontend targets modern
     * browsers on a known network. The browser sends an Origin header with the
     * handshake but does not enforce CORS on it, so the server rejects any
     * origin outside the configured list with 403.
     */
    @Override
    public void registerStompEndpoints(StompEndpointRegistry registry) {
        registry.addEndpoint("/ws")
                .setAllowedOrigins(allowedOrigins);
    }

    /*
     * In-memory broker for server-to-browser fan-out on /topic. No application
     * destination prefix (/app): browsers only subscribe, and operator actions
     * such as acknowledge go through REST.
     */
    @Override
    public void configureMessageBroker(MessageBrokerRegistry registry) {
        registry.enableSimpleBroker("/topic");
    }

    /*
     * Browsers only subscribe. Without this guard a client SEND to /topic/** is
     * routed straight to the simple broker and fanned out to every subscriber
     * (spoofed broadcast); the origin check does not stop clients that omit the
     * Origin header or script running on an allowed origin.
     */
    @Override
    public void configureClientInboundChannel(ChannelRegistration registration) {
        registration.interceptors(new InboundFrameGuard());
    }

    /*
     * Each browser session is wrapped in a ConcurrentWebSocketSessionDecorator
     * built from these limits. A send that finds another write in progress only
     * queues its message and returns, so a stuck browser fills its own buffer
     * instead of blocking the publishing thread. Exceeding either limit closes
     * that session (4500) and drops its queue; clients recover by reconnecting
     * and re-reading state over REST. Set explicitly rather than relying on
     * Spring's defaults so the policy is visible; see application.yml.
     * toIntExact: the setters take int, and an overflowing value must fail
     * startup instead of wrapping to a nonsense limit.
     */
    @Override
    public void configureWebSocketTransport(WebSocketTransportRegistration registration) {
        registration.setSendTimeLimit(Math.toIntExact(sendTimeLimit.toMillis()));
        registration.setSendBufferSizeLimit(Math.toIntExact(sendBufferSizeLimit.toBytes()));
    }
}
