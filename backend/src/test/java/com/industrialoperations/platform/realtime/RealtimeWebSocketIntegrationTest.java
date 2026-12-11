package com.industrialoperations.platform.realtime;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.lang.reflect.Type;
import java.util.ArrayList;
import java.util.List;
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
import org.springframework.messaging.converter.StringMessageConverter;
import org.springframework.messaging.simp.SimpMessagingTemplate;
import org.springframework.messaging.simp.stomp.StompFrameHandler;
import org.springframework.messaging.simp.stomp.StompHeaders;
import org.springframework.messaging.simp.stomp.StompSession;
import org.springframework.messaging.simp.stomp.StompSessionHandlerAdapter;
import org.springframework.web.socket.WebSocketHttpHeaders;
import org.springframework.web.socket.client.standard.StandardWebSocketClient;
import org.springframework.web.socket.messaging.SubProtocolWebSocketHandler;
import org.springframework.web.socket.messaging.WebSocketStompClient;

import com.industrialoperations.platform.AbstractIntegrationTest;

/**
 * End-to-end checks of the STOMP endpoint over a real WebSocket: the origin allowlist on the
 * handshake and the {@link InboundFrameGuard} on the clientInboundChannel. Also pins that the
 * slow-client send limits from configuration reach the handler that decorates every session.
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
    private static final long TIMEOUT_SECONDS = 5;

    @LocalServerPort
    private int port;

    @Autowired
    private SimpMessagingTemplate messagingTemplate;

    @Autowired
    private SubProtocolWebSocketHandler subProtocolWebSocketHandler;

    private WebSocketStompClient stompClient;
    private final List<StompSession> sessions = new ArrayList<>();

    @BeforeEach
    void setUp() {
        stompClient = new WebSocketStompClient(new StandardWebSocketClient());
        stompClient.setMessageConverter(new StringMessageConverter());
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
        awaitSubscriptionActive(received);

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
    private void awaitSubscriptionActive(BlockingQueue<String> received) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(TIMEOUT_SECONDS);
        while (System.nanoTime() < deadline) {
            messagingTemplate.convertAndSend(TOPIC, "warm-up");
            if (received.poll(100, TimeUnit.MILLISECONDS) != null) {
                return;
            }
        }
        throw new AssertionError("Subscription to " + TOPIC + " was not active within " + TIMEOUT_SECONDS + "s");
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
}
