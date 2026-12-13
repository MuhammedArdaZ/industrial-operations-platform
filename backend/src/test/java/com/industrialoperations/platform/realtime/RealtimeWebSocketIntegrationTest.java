package com.industrialoperations.platform.realtime;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

import java.lang.reflect.Type;
import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.SpringBootTest.WebEnvironment;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.messaging.MessageHeaders;
import org.springframework.messaging.converter.StringMessageConverter;
import org.springframework.messaging.simp.SimpMessagingTemplate;
import org.springframework.messaging.simp.stomp.StompFrameHandler;
import org.springframework.messaging.simp.stomp.StompHeaders;
import org.springframework.messaging.simp.stomp.StompSession;
import org.springframework.messaging.simp.stomp.StompSessionHandlerAdapter;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.util.MimeType;
import org.springframework.util.MimeTypeUtils;
import org.springframework.web.socket.WebSocketHttpHeaders;
import org.springframework.web.socket.client.standard.StandardWebSocketClient;
import org.springframework.web.socket.messaging.SubProtocolWebSocketHandler;
import org.springframework.web.socket.messaging.WebSocketStompClient;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.industrialoperations.platform.AbstractIntegrationTest;
import com.industrialoperations.platform.alert.AlertEvent;
import com.industrialoperations.platform.alert.AlertEventType;
import com.industrialoperations.platform.alert.AlertRuleType;
import com.industrialoperations.platform.alert.AlertSeverity;
import com.industrialoperations.platform.alert.AlertStatus;
import com.industrialoperations.platform.state.MachineStateEvent;

import io.micrometer.core.instrument.MeterRegistry;

/**
 * End-to-end checks of the STOMP endpoint over a real WebSocket: the origin allowlist on the
 * handshake and the {@link InboundFrameGuard} on the clientInboundChannel. Also pins that the
 * slow-client send limits from configuration reach the handler that decorates every session,
 * the JSON wire contract of the pushed events (ADR-013, section 4), and that the WebSocket
 * session metrics read the handler that serves /ws.
 *
 * <p>RANDOM_PORT starts the embedded server (the base class uses a MOCK web environment), so this
 * class gets its own application context. Unlike {@link InboundFrameGuardTest}, these tests fail
 * if the guard is not registered in {@link WebSocketConfig}.
 */
@SpringBootTest(webEnvironment = WebEnvironment.RANDOM_PORT,
        properties = {
                "platform.realtime.allowed-origins=" + RealtimeWebSocketIntegrationTest.ALLOWED_ORIGIN,
                // Deliberately not Spring's defaults (10s / 512KB): if WebSocketConfig stopped
                // applying the properties, the handler would keep its defaults and the limits
                // test would still pass.
                "platform.realtime.send-time-limit=3s",
                "platform.realtime.send-buffer-size-limit=64KB"
        })
class RealtimeWebSocketIntegrationTest extends AbstractIntegrationTest {

    static final String ALLOWED_ORIGIN = "http://localhost:5173";
    private static final String FOREIGN_ORIGIN = "http://localhost:5500";
    private static final String TOPIC = "/topic/guard-check";
    private static final String WARM_UP = "warm-up";
    private static final long TIMEOUT_SECONDS = 5;

    // Literals on purpose, as in WebSocketSessionMetricsTest: they are the Grafana contract.
    private static final String ACTIVE_SESSIONS = "websocket.sessions.active";
    private static final String LIMIT_EXCEEDED_SESSIONS = "websocket.sessions.limit_exceeded";

    // Only parses JSON text into trees; it plays no part in how the server serializes events.
    private static final ObjectMapper JSON = new ObjectMapper();

    @LocalServerPort
    private int port;

    @Autowired
    private SimpMessagingTemplate messagingTemplate;

    @Autowired
    private SubProtocolWebSocketHandler subProtocolWebSocketHandler;

    @Autowired
    private ApplicationEventPublisher eventPublisher;

    @Autowired
    private TransactionTemplate transactionTemplate;

    @Autowired
    private MeterRegistry meterRegistry;

    private WebSocketStompClient stompClient;
    private final List<StompSession> sessions = new ArrayList<>();

    @BeforeEach
    void setUp() {
        stompClient = new WebSocketStompClient(new StandardWebSocketClient());
        stompClient.setMessageConverter(new RawTextMessageConverter());
    }

    @AfterEach
    void tearDown() {
        sessions.stream().filter(StompSession::isConnected).forEach(StompSession::disconnect);
    }

    @Test
    void shouldAcceptHandshakeFromAllowedOrigin() throws Exception {
        StompSession session = connect(ALLOWED_ORIGIN, new StompSessionHandlerAdapter() { });

        assertThat(session.isConnected()).isTrue();
    }

    @Test
    void shouldRejectHandshakeFromForeignOriginWith403() {
        assertThatThrownBy(() -> connect(FOREIGN_ORIGIN, new StompSessionHandlerAdapter() { }))
                .isInstanceOf(ExecutionException.class)
                .rootCause()
                .hasMessageContaining("403");
    }

    @Test
    void shouldRejectClientSendWithErrorFrameAndNeverBroadcastIt() throws Exception {
        BlockingQueue<String> received = new LinkedBlockingQueue<>();
        StompSession subscriber = connect(ALLOWED_ORIGIN, new StompSessionHandlerAdapter() { });
        subscriber.subscribe(TOPIC, collectInto(received));
        awaitSubscriptionActive(TOPIC, received);

        CompletableFuture<String> errorMessage = new CompletableFuture<>();
        StompSession attacker = connect(ALLOWED_ORIGIN, new StompSessionHandlerAdapter() {
            @Override
            public void handleFrame(StompHeaders headers, Object payload) {
                // Called for ERROR frames; the "message" header carries the exception message.
                errorMessage.complete(headers.getFirst("message"));
            }
        });

        attacker.send(TOPIC, "{\"version\":999999}");

        // Our fixed message, not Spring's "Failed to send message to ExecutorSubscribableChannel":
        // the guard rejected the frame on purpose instead of failing with an NPE.
        assertThat(errorMessage.get(TIMEOUT_SECONDS, TimeUnit.SECONDS)).isEqualTo("Client frame not permitted.");

        // Server-side marker sent after the rejection: everything the subscriber sees up to it
        // must be warm-up markers, never the spoofed payload.
        messagingTemplate.convertAndSend(TOPIC, "after-rejection");
        String next;
        do {
            next = received.poll(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            assertThat(next).as("subscriber should receive the marker").isNotNull();
            assertThat(next).doesNotContain("999999");
        } while (!next.equals("after-rejection"));
    }

    @Test
    void shouldApplyConfiguredSendLimitsToSessionHandler() {
        // The handler passes these to the ConcurrentWebSocketSessionDecorator it builds for each
        // session (see SlowClientSessionLimitsTest for what the decorator does with them).
        assertThat(subProtocolWebSocketHandler.getSendTimeLimit()).isEqualTo(3_000);
        assertThat(subProtocolWebSocketHandler.getSendBufferSizeLimit()).isEqualTo(64 * 1024);
    }

    /*
     * Wire contract tests. The browser reads field names as plain strings (msg.version), not
     * through the Java record, so these tests do the same: the payload is taken as raw JSON text
     * and compared with a hand-written expected document. Deserializing into AlertEvent instead
     * would rename together with the record and stay green while the dashboard breaks.
     *
     * The events are built by hand and published inside an empty transaction: the subject here
     * is record -> JSON -> WebSocket, not how AlertService fills the record (covered in
     * RealtimeEventPublisherIntegrationTest). The transaction is still required, because the
     * AFTER_COMMIT listener silently drops events published outside one.
     */
    @Test
    void shouldPushAlertEventWithStableJsonContract() throws Exception {
        BlockingQueue<String> received = subscribeAndWarmUp("/topic/alerts");

        AlertEvent event = new AlertEvent(
                AlertEventType.CREATED,
                UUID.fromString("11111111-1111-1111-1111-111111111111"),
                UUID.fromString("22222222-2222-2222-2222-222222222222"),
                "sensor-temp-01",
                AlertRuleType.HIGH_TEMPERATURE,
                AlertSeverity.CRITICAL,
                AlertStatus.ACTIVE,
                new BigDecimal("95.50"),
                new BigDecimal("90.00"),
                Instant.parse("2026-12-11T10:15:30Z"),
                null,
                null,
                3L);
        publishInCommittedTransaction(event);

        assertThat(parse(pollIgnoringWarmUps(received))).isEqualTo(parse("""
                {
                  "eventType": "CREATED",
                  "alertId": "11111111-1111-1111-1111-111111111111",
                  "machineId": "22222222-2222-2222-2222-222222222222",
                  "sensorId": "sensor-temp-01",
                  "ruleType": "HIGH_TEMPERATURE",
                  "severity": "CRITICAL",
                  "status": "ACTIVE",
                  "currentValue": 95.50,
                  "thresholdValue": 90.00,
                  "triggeredAt": "2026-12-11T10:15:30Z",
                  "acknowledgedAt": null,
                  "resolvedAt": null,
                  "version": 3
                }
                """));
    }

    @Test
    void shouldPushMachineStateEventWithStableJsonContract() throws Exception {
        BlockingQueue<String> received = subscribeAndWarmUp("/topic/machine-states");

        MachineStateEvent event = new MachineStateEvent(
                UUID.fromString("22222222-2222-2222-2222-222222222222"),
                "sensor-temp-01",
                Instant.parse("2026-12-11T10:15:30Z"),
                Instant.parse("2026-12-11T10:15:30.250Z"),
                new BigDecimal("72.40"),
                new BigDecimal("0.35"),
                41L);
        publishInCommittedTransaction(event);

        assertThat(parse(pollIgnoringWarmUps(received))).isEqualTo(parse("""
                {
                  "machineId": "22222222-2222-2222-2222-222222222222",
                  "sensorId": "sensor-temp-01",
                  "occurredAt": "2026-12-11T10:15:30Z",
                  "receivedAt": "2026-12-11T10:15:30.250Z",
                  "temperature": 72.40,
                  "vibration": 0.35,
                  "version": 41
                }
                """));
    }

    /*
     * Session metrics. WebSocketSessionMetricsTest feeds the meters mocked stats; these tests
     * check the wiring in the real context: the meters must read the stats of the handler that
     * serves /ws, so a real STOMP connection moves the gauge. If the stats were not connected,
     * both meters would report NaN and neither test could pass.
     */
    @Test
    void shouldCountActiveWebSocketSessionInGauge() throws Exception {
        // Sessions that earlier tests in this class disconnected may still be closing on the
        // server, so wait for a clean start instead of asserting it.
        awaitActiveSessions(0);

        StompSession session = connect(ALLOWED_ORIGIN, new StompSessionHandlerAdapter() { });
        awaitActiveSessions(1);

        // disconnect() returns before the server has handled the close; the server lowers the
        // count later, on its own thread, so this has to poll as well.
        session.disconnect();
        awaitActiveSessions(0);
    }

    @Test
    void shouldReportZeroLimitExceededSessionsFromRealHandler() {
        // Zero, not NaN: NaN would mean the stats are not connected to the handler. No test in
        // this class exceeds the send limits; SlowClientSessionLimitsTest covers that path.
        assertThat(meterRegistry.get(LIMIT_EXCEEDED_SESSIONS).functionCounter().count()).isZero();
    }

    private void awaitActiveSessions(double expected) {
        await().atMost(Duration.ofSeconds(TIMEOUT_SECONDS)).untilAsserted(() ->
                assertThat(meterRegistry.get(ACTIVE_SESSIONS).gauge().value())
                        .as("active WebSocket sessions")
                        .isEqualTo(expected));
    }

    private StompSession connect(String origin, StompSessionHandlerAdapter handler) throws Exception {
        WebSocketHttpHeaders headers = new WebSocketHttpHeaders();
        headers.setOrigin(origin);
        StompSession session = stompClient
                .connectAsync("ws://localhost:{port}/ws", headers, handler, port)
                .get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
        sessions.add(session);
        return session;
    }

    /*
     * SUBSCRIBE is processed asynchronously and the simple broker sends no receipt, so publish
     * warm-up markers until one arrives; after that the subscription is known to be registered.
     */
    private void awaitSubscriptionActive(String topic, BlockingQueue<String> received) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(TIMEOUT_SECONDS);
        while (System.nanoTime() < deadline) {
            messagingTemplate.convertAndSend(topic, WARM_UP);
            if (received.poll(100, TimeUnit.MILLISECONDS) != null) {
                return;
            }
        }
        throw new AssertionError("Subscription to " + topic + " was not active within " + TIMEOUT_SECONDS + "s");
    }

    private BlockingQueue<String> subscribeAndWarmUp(String topic) throws Exception {
        BlockingQueue<String> received = new LinkedBlockingQueue<>();
        StompSession subscriber = connect(ALLOWED_ORIGIN, new StompSessionHandlerAdapter() { });
        subscriber.subscribe(topic, collectInto(received));
        awaitSubscriptionActive(topic, received);
        return received;
    }

    private void publishInCommittedTransaction(Object event) {
        transactionTemplate.executeWithoutResult(status -> eventPublisher.publishEvent(event));
    }

    // Several warm-up markers may still be in flight when the subscription is confirmed.
    private static String pollIgnoringWarmUps(BlockingQueue<String> received) throws InterruptedException {
        String next;
        do {
            next = received.poll(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            assertThat(next).as("subscriber should receive the pushed event").isNotNull();
        } while (next.equals(WARM_UP));
        return next;
    }

    private static JsonNode parse(String json) throws Exception {
        return JSON.readTree(json);
    }

    private static StompFrameHandler collectInto(BlockingQueue<String> received) {
        return new StompFrameHandler() {
            @Override
            public Type getPayloadType(StompHeaders headers) {
                return String.class;
            }

            @Override
            public void handleFrame(StompHeaders headers, Object payload) {
                received.add((String) payload);
            }
        };
    }

    /*
     * Hands every payload to the test as raw text. Warm-up markers arrive as text/plain, pushed
     * events as application/json. A plain StringMessageConverter rejects JSON frames, and the
     * client reports that only to StompSessionHandler.handleException, which the adapter leaves
     * empty: the subscriber would simply never see the event.
     */
    private static final class RawTextMessageConverter extends StringMessageConverter {

        @Override
        protected boolean supportsMimeType(MessageHeaders headers) {
            MimeType type = getMimeType(headers);
            return type == null
                    || MimeTypeUtils.TEXT_PLAIN.isCompatibleWith(type)
                    || MimeTypeUtils.APPLICATION_JSON.isCompatibleWith(type);
        }
    }
}
