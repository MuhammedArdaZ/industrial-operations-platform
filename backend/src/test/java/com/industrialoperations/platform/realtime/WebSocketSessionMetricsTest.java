package com.industrialoperations.platform.realtime;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.web.socket.config.WebSocketMessageBrokerStats;
import org.springframework.web.socket.messaging.SubProtocolWebSocketHandler;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;

/**
 * Unit tests for {@link WebSocketSessionMetrics}.
 *
 * <p>Metric names are written as literals on purpose: they are the contract with the Grafana
 * dashboard, so renaming a metric in production code must break a test.
 */
class WebSocketSessionMetricsTest {

    private static final String ACTIVE_SESSIONS = "websocket.sessions.active";
    private static final String LIMIT_EXCEEDED_SESSIONS = "websocket.sessions.limit_exceeded";

    private final SimpleMeterRegistry registry = new SimpleMeterRegistry();
    private final WebSocketMessageBrokerStats brokerStats = mock(WebSocketMessageBrokerStats.class);
    private final SubProtocolWebSocketHandler.Stats sessionStats =
            mock(SubProtocolWebSocketHandler.Stats.class);

    // Registering happens before any stubbing in the tests. That only works because the
    // meters read the stats when they are scraped, not when they are registered.
    @BeforeEach
    void registerMetrics() {
        new WebSocketSessionMetrics(registry, brokerStats);
    }

    // Reading the same gauge twice after changing the stub is what proves the value is
    // read on every scrape. A gauge that snapshots the count at registration fails the
    // first assertion (nothing is stubbed yet, so it holds NaN). A gauge that caches its
    // first read passes the first assertion and fails the second.
    @Test
    void shouldReadActiveSessionsOnEveryScrape() {
        when(brokerStats.getWebSocketSessionStats()).thenReturn(sessionStats);

        when(sessionStats.getWebSocketSessions()).thenReturn(3);
        assertThat(activeSessions()).isEqualTo(3.0);

        when(sessionStats.getWebSocketSessions()).thenReturn(1);
        assertThat(activeSessions()).isEqualTo(1.0);
    }

    @Test
    void shouldReadLimitExceededSessionsOnEveryScrape() {
        when(brokerStats.getWebSocketSessionStats()).thenReturn(sessionStats);

        when(sessionStats.getLimitExceededSessions()).thenReturn(2);
        assertThat(limitExceededSessions()).isEqualTo(2.0);

        when(sessionStats.getLimitExceededSessions()).thenReturn(5);
        assertThat(limitExceededSessions()).isEqualTo(5.0);
    }

    // Null stats mean the STOMP handler is not wired, so the value is unknown. Reporting
    // 0 would look like "no browsers connected"; NaN shows up as a gap in Grafana.
    // isNaN() is required here: Double.NaN is not equal to itself.
    @Test
    void shouldReportNaNWhenSessionStatsAreUnavailable() {
        when(brokerStats.getWebSocketSessionStats()).thenReturn(null);

        assertThat(activeSessions()).isNaN();
        assertThat(limitExceededSessions()).isNaN();
    }

    private double activeSessions() {
        return registry.get(ACTIVE_SESSIONS).gauge().value();
    }

    private double limitExceededSessions() {
        return registry.get(LIMIT_EXCEEDED_SESSIONS).functionCounter().count();
    }
}
