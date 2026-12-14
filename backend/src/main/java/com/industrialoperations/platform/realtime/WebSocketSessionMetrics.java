package com.industrialoperations.platform.realtime;

import org.springframework.stereotype.Component;
import org.springframework.web.socket.config.WebSocketMessageBrokerStats;

import io.micrometer.core.instrument.FunctionCounter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;

@Component
public class WebSocketSessionMetrics {

    public WebSocketSessionMetrics(MeterRegistry registry, WebSocketMessageBrokerStats brokerStats) {
        Gauge.builder("websocket.sessions.active", brokerStats, stats -> {
            var sessionStats = stats.getWebSocketSessionStats();
            return sessionStats == null ? Double.NaN : sessionStats.getWebSocketSessions();
        })
        .description("Counting active STOMP WebSocket sessions")
        .register(registry);

        FunctionCounter.builder("websocket.sessions.limit_exceeded", brokerStats, stats -> {
            var sessionStats = stats.getWebSocketSessionStats();
            return sessionStats == null ? Double.NaN : sessionStats.getLimitExceededSessions();
        })
        .description("Cumulative number of WebSocket sessions closed for exceeding the send time or buffer size limit")
        .register(registry);
    }

}
