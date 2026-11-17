package io.openvidu.server.kurento.endpoint;

import static org.junit.Assert.*;
import static org.mockito.Mockito.*;
import static org.junit.jupiter.api.Assertions.assertThrows;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.*;
import org.kurento.client.*;
import org.mockito.ArgumentCaptor;

public class EvidenceRecorderConnectionsTest {
    private ScheduledExecutorService scheduler;
    private EvidenceRecorderConnections guard;
    private MediaElement source;
    private RecorderEndpoint recorder;
    @Before public void setup() {
        scheduler = Executors.newSingleThreadScheduledExecutor();
        guard = new EvidenceRecorderConnections(scheduler, 100);
        source = mock(MediaElement.class);
        recorder = mock(RecorderEndpoint.class);
        guard.connect(source, recorder);
    }
    @After public void cleanup() throws Exception {
        scheduler.shutdownNow();
        assertTrue(scheduler.awaitTermination(2, TimeUnit.SECONDS));
    }
    @SuppressWarnings("unchecked") private Continuation<Void> callback() {
        ArgumentCaptor<Continuation<Void>> captor = ArgumentCaptor.forClass(Continuation.class);
        verify(source, atLeastOnce()).disconnect(eq(recorder), eq(MediaType.AUDIO), captor.capture());
        return captor.getAllValues().get(captor.getAllValues().size()-1);
    }
    @Test public void publisherAndRecorderShareOneDisconnect() throws Exception {
        CompletableFuture<Void> stop = guard.disconnect(recorder);
        CompletableFuture<Void> close = guard.close();
        assertFalse(stop.isDone()); assertFalse(close.isDone());
        callback().onSuccess(null);
        stop.get(1, TimeUnit.SECONDS); close.get(1, TimeUnit.SECONDS);
        verify(source).disconnect(eq(recorder), eq(MediaType.AUDIO), any(Continuation.class));
    }
    @Test public void missingCallbackDoesNotPermitReleaseAndRetries() throws Exception {
        CompletableFuture<Void> close = guard.close();
        assertThrows(TimeoutException.class, () -> close.get(30, TimeUnit.MILLISECONDS));
        verify(source, timeout(1000).atLeast(2)).disconnect(eq(recorder), eq(MediaType.AUDIO), any(Continuation.class));
        assertFalse(close.isDone());
        callback().onSuccess(null);
        close.get(1, TimeUnit.SECONDS);
    }
    @Test public void rpcErrorDefersReleaseUntilRetrySucceeds() throws Exception {
        CompletableFuture<Void> close = guard.close();
        callback().onError(new IllegalStateException("transport timeout"));
        assertFalse(close.isDone());
        verify(source, timeout(1000).atLeast(2)).disconnect(eq(recorder), eq(MediaType.AUDIO), any(Continuation.class));
        callback().onSuccess(null);
        close.get(1, TimeUnit.SECONDS);
    }
    @Test public void alreadyGoneCompletesWithoutRetry() throws Exception {
        CompletableFuture<Void> close = guard.close();
        callback().onError(new IllegalStateException("MEDIA_OBJECT_NOT_FOUND"));
        close.get(1, TimeUnit.SECONDS);
    }
    @Test public void synchronousSubmissionErrorDoesNotRelease() throws Exception {
        doThrow(new IllegalStateException("socket closed")).when(source)
                .disconnect(eq(recorder), eq(MediaType.AUDIO), any(Continuation.class));
        CompletableFuture<Void> close = guard.close();
        assertFalse(close.isDone());
        doAnswer(call -> { ((Continuation<Void>)call.getArgument(2)).onSuccess(null); return null; })
                .when(source).disconnect(eq(recorder), eq(MediaType.AUDIO), any(Continuation.class));
        close.get(2, TimeUnit.SECONDS);
    }
    @Test public void lateAndDuplicateCallbacksReleaseExactlyOnce() throws Exception {
        AtomicInteger releases = new AtomicInteger();
        CompletableFuture<Void> close = guard.close();
        close.thenRun(releases::incrementAndGet);
        Continuation<Void> first = callback();
        verify(source, timeout(1000).atLeast(2)).disconnect(eq(recorder), eq(MediaType.AUDIO), any(Continuation.class));
        Continuation<Void> second = callback();
        first.onSuccess(null); second.onSuccess(null); first.onError(new IllegalStateException("late error"));
        assertEquals(1, releases.get());
        assertTrue(guard.close().isDone());
    }
    @Test public void connectAfterCloseRejected() {
        guard.close();
        RecorderEndpoint late = mock(RecorderEndpoint.class);
        assertThrows(IllegalStateException.class, () -> guard.connect(source, late));
        verify(source, never()).connect(late, MediaType.AUDIO);
    }
    @Test public void failedConnectStillRequiresDisconnectBeforeRelease() throws Exception {
        RecorderEndpoint failed = mock(RecorderEndpoint.class);
        doThrow(new IllegalStateException("connect timeout")).when(source).connect(failed, MediaType.AUDIO);
        assertThrows(IllegalStateException.class, () -> guard.connect(source, failed));
        CompletableFuture<Void> detached = guard.disconnect(failed);
        assertFalse(detached.isDone());
        verify(source).disconnect(eq(failed), eq(MediaType.AUDIO), any(Continuation.class));
    }

    @Test public void reconnectTransfersOldRecorderOwnership() throws Exception {
        io.openvidu.server.kurento.core.KurentoParticipant owner = mock(io.openvidu.server.kurento.core.KurentoParticipant.class);
        when(owner.getToken()).thenReturn(mock(io.openvidu.server.core.Token.class));
        io.openvidu.server.config.OpenviduConfig config = mock(io.openvidu.server.config.OpenviduConfig.class);
        PassThrough pass = mock(PassThrough.class);
        PublisherEndpoint old = new PublisherEndpoint(EndpointType.WEBRTC_ENDPOINT, owner, "old", null, config, pass);
        PublisherEndpoint replacement = new PublisherEndpoint(EndpointType.WEBRTC_ENDPOINT, owner, "new", null, config, pass);
        org.springframework.test.util.ReflectionTestUtils.setField(old, "connected", true);
        org.springframework.test.util.ReflectionTestUtils.setField(replacement, "connected", true);
        old.connectEvidenceRecorder(recorder);
        replacement.inheritEvidenceRecorders(old);
        CompletableFuture<Void> close = replacement.closeEvidenceRecorders();
        assertFalse(close.isDone());
        ArgumentCaptor<Continuation<Void>> callback = ArgumentCaptor.forClass(Continuation.class);
        verify(pass).disconnect(eq(recorder), eq(MediaType.AUDIO), callback.capture());
        callback.getValue().onSuccess(null);
        close.get(1,TimeUnit.SECONDS);
        assertThrows(IllegalStateException.class, () -> old.connectEvidenceRecorder(mock(RecorderEndpoint.class)));
    }

    @Test public void pipelineWaitsForPublisherBarrier() throws Exception {
        io.openvidu.server.kurento.core.KurentoSession session = new io.openvidu.server.kurento.core.KurentoSession(
            new io.openvidu.server.core.Session("test", null, null, null),
            mock(io.openvidu.server.kurento.kms.Kms.class), null, null);
        MediaPipeline pipeline = mock(MediaPipeline.class);
        org.springframework.test.util.ReflectionTestUtils.setField(session, "pipeline", pipeline);
        org.springframework.test.util.ReflectionTestUtils.setField(session, "pipelineLatch", new CountDownLatch(0));
        PublisherEndpoint publisher = mock(PublisherEndpoint.class);
        CompletableFuture<Void> detached = new CompletableFuture<>();
        when(publisher.closeEvidenceRecorders()).thenReturn(detached);
        CompletableFuture<Void> finished = new CompletableFuture<>();
        when(publisher.evidenceRecordersFinished()).thenReturn(finished);
        session.registerEvidencePublisher(publisher);
        session.close(null);
        verify(pipeline, never()).release(any(Continuation.class));
        detached.complete(null);
        verify(pipeline, never()).release(any(Continuation.class));
        finished.complete(null);
        verify(pipeline).release(any(Continuation.class));
    }

    @Test public void disconnectedRecorderRemainsOwnedUntilStopCompletes() throws Exception {
        CompletableFuture<Void> detached = guard.close();
        callback().onSuccess(null);
        assertTrue(detached.isDone());
        CompletableFuture<Void> finished = guard.finished();
        assertFalse(finished.isDone());
        assertTrue(guard.disconnect(recorder).isDone());
        guard.finish(recorder);
        finished.get(1, TimeUnit.SECONDS);
        assertTrue(guard.finished().isDone());
    }
}
