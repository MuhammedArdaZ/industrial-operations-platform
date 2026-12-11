package com.industrialoperations.platform.realtime;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.web.socket.CloseStatus;
import org.springframework.web.socket.TextMessage;
import org.springframework.web.socket.WebSocketSession;
import org.springframework.web.socket.handler.ConcurrentWebSocketSessionDecorator;
import org.springframework.web.socket.handler.SessionLimitExceededException;

/**
 * Characterization test for the Spring behaviour our slow-client decision
 * relies on:
 * with the default TERMINATE strategy, a session that exceeds sendTimeLimit or
 * sendBufferSizeLimit is marked unreliable (close status 4500) and stops
 * accepting
 * messages. Pins that assumption across Spring upgrades.
 */
@Timeout(value = 5, unit = TimeUnit.SECONDS)
class SlowClientSessionLimitsTest {

    private final WebSocketSession delegate = mock(WebSocketSession.class);
    private final CountDownLatch insideSend = new CountDownLatch(1);
    private final CountDownLatch releaseSend = new CountDownLatch(1);
    private final ExecutorService stuckSender = Executors.newSingleThreadExecutor();

    @BeforeEach
    void makeDelegateHangOnSend() throws Exception {
        doAnswer(invocation -> {
            insideSend.countDown();
            releaseSend.await();
            return null;
        }).when(delegate).sendMessage(any());
    }

    @AfterEach
    void unblockStuckSender() {
        releaseSend.countDown();
        stuckSender.shutdownNow();
    }

    @Test
    void shouldTerminateSessionWhenBufferLimitIsExceededWhileSendIsStuck() throws Exception {
        // sendTimeLimit large so only the buffer limit can trigger
        ConcurrentWebSocketSessionDecorator session = new ConcurrentWebSocketSessionDecorator(delegate, 60_000, 1024);

        // A: the first sender takes flushLock and hangs inside the socket write.
        // Its payload is subtracted from the buffer size *before* the write, so
        // only messages queued behind it count towards the limit.
        startStuckSend(session);

        // B1: flushLock is taken → message is queued; 600 <= 1024 → accepted
        session.sendMessage(payloadOfBytes(600));
        assertThat(session.getBufferSize()).isEqualTo(600);

        // B2: 1200 > 1024 → TERMINATE strategy marks the session unreliable
        assertThatThrownBy(() -> session.sendMessage(payloadOfBytes(600)))
                .isInstanceOfSatisfying(SessionLimitExceededException.class,
                        ex -> assertThat(ex.getStatus()).isEqualTo(CloseStatus.SESSION_NOT_RELIABLE));

        // B3: once limitExceeded is set, sends are dropped silently, no exception.
        // Closing the socket is the caller's job (SubProtocolWebSocketHandler).
        session.sendMessage(payloadOfBytes(10));

        // only A ever reached the socket; B1..B3 never left the buffer
        verify(delegate, times(1)).sendMessage(any());
    }

    @Test
    void shouldDetectSendTimeLimitOnlyWhenNextMessageArrives() throws Exception {
        // buffer limit large so only the time limit can trigger
        ConcurrentWebSocketSessionDecorator session = new ConcurrentWebSocketSessionDecorator(delegate, 100,
                1024 * 1024);

        Future<?> stuck = startStuckSend(session);

        // lower bound, not a race: we only need "at least 100 ms have passed"
        Thread.sleep(200);

        // The limit is already exceeded, yet nothing reacted: no timer interrupted
        // the stuck write and nobody closed the socket. The check is passive.
        assertThat(session.getTimeSinceSendStarted()).isGreaterThan(100);
        assertThat(stuck).isNotDone();
        verify(delegate, never()).close(any());

        // B: the next message is what runs checkSessionLimits() and trips the limit
        assertThatThrownBy(() -> session.sendMessage(payloadOfBytes(10)))
                .isInstanceOfSatisfying(SessionLimitExceededException.class,
                        ex -> assertThat(ex.getStatus()).isEqualTo(CloseStatus.SESSION_NOT_RELIABLE));
    }

    /**
     * Sends one message from {@link #stuckSender} and returns only once that
     * thread is inside {@code delegate.sendMessage}, i.e. it holds flushLock.
     * Without this wait the test thread could take flushLock first and nothing
     * would be "stuck".
     */
    private Future<?> startStuckSend(ConcurrentWebSocketSessionDecorator session) throws InterruptedException {
        Future<?> stuck = stuckSender.submit(() -> {
            session.sendMessage(payloadOfBytes(100));
            return null;
        });
        assertThat(insideSend.await(2, TimeUnit.SECONDS))
                .as("stuck sender reached delegate.sendMessage")
                .isTrue();
        return stuck;
    }

    private static TextMessage payloadOfBytes(int size) {
        String message = "b".repeat(size);
        return new TextMessage(message);
    }
}