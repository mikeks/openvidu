package io.openvidu.server.recording.service;

import static org.junit.Assert.*;
import static org.mockito.Mockito.*;
import java.io.File;
import java.lang.reflect.Constructor;
import java.nio.file.Files;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.*;
import org.kurento.client.*;
import org.springframework.test.util.ReflectionTestUtils;
import io.openvidu.server.core.Session;
import io.openvidu.server.kurento.endpoint.PublisherEndpoint;

public class EvidenceRecordingServiceTest {
    private EvidenceRecordingService service;
    private RecorderEndpoint recorder;
    private PublisherEndpoint publisher;
    private Session session;
    private File source, target;
    private Object active;
    private final AtomicReference<EventListener<StoppedEvent>> stopped = new AtomicReference<>();
    private final AtomicReference<EventListener<ErrorEvent>> error = new AtomicReference<>();

    @Before public void setup() throws Exception {
        service = new EvidenceRecordingService(100);
        recorder = mock(RecorderEndpoint.class);
        publisher = mock(PublisherEndpoint.class);
        session = mock(Session.class);
        when(session.getSessionId()).thenReturn("local-test");
        when(publisher.disconnectEvidenceRecorder(recorder)).thenReturn(CompletableFuture.completedFuture(null));
        source = Files.createTempFile("recorder-test", ".webm").toFile();
        target = new File(source.getParent(), source.getName() + ".final");
        Constructor<?> constructor = Class.forName(EvidenceRecordingService.class.getName() + "$ActiveEvidenceRecording")
                .getDeclaredConstructors()[0];
        constructor.setAccessible(true);
        active = constructor.newInstance(recorder, publisher, source, 1L, session, "local-test", 1, "connection", 1L);
        doAnswer(call -> { stopped.set(call.getArgument(0)); return mock(ListenerSubscription.class); })
                .when(recorder).addStoppedListener(any());
        doAnswer(call -> { error.set(call.getArgument(0)); return mock(ListenerSubscription.class); })
                .when(recorder).addErrorListener(any());
    }
    @After public void cleanup() throws Exception {
        for (String field : new String[]{"evidenceKurentoExecutor", "evidenceStopScheduler"}) {
            ExecutorService executor = (ExecutorService)ReflectionTestUtils.getField(service, field);
            executor.shutdownNow(); assertTrue(executor.awaitTermination(2, TimeUnit.SECONDS));
        }
        source.delete(); target.delete();
    }
    private void stop(boolean restart) {
        ReflectionTestUtils.invokeMethod(service, "stopRecorder", active, target, "unit-test", restart);
    }
    private void drain() throws Exception {
        ((ExecutorService)ReflectionTestUtils.getField(service, "evidenceKurentoExecutor")).submit(() -> {}).get(2, TimeUnit.SECONDS);
    }
    @Test public void successfulStopFinalizesOnceAfterDisconnect() throws Exception {
        doAnswer(call -> { StoppedEvent event = mock(StoppedEvent.class); when(event.getTimestampMillis()).thenReturn("1");
            stopped.get().onEvent(event); return null; }).when(recorder).stop(any(Continuation.class));
        stop(false); stop(false); drain();
        assertTrue(target.exists()); assertFalse(source.exists());
        verify(recorder).release(); verify(recorder).stop(any(Continuation.class));
    }
    @Test public void missingStopCallbackTimesOutWithoutFinalizingOrRestarting() throws Exception {
        stop(true); drain();
        assertTrue(source.exists()); assertFalse(target.exists());
        verify(recorder).release(); verify(publisher, never()).getPipeline();
        stopped.get().onEvent(mock(StoppedEvent.class));
        assertFalse(target.exists()); verify(recorder).release();
    }
    @Test public void rpcErrorDoesNotMarkPartialRecordingFinal() throws Exception {
        doAnswer(call -> { ((Continuation<Void>)call.getArgument(0)).onError(new IllegalStateException("RPC failed")); return null; })
                .when(recorder).stop(any(Continuation.class));
        stop(true); drain();
        assertTrue(source.exists()); assertFalse(target.exists());
        verify(recorder).release(); verify(publisher, never()).getPipeline();
    }
    @Test public void errorEventWakesWaiterWithoutFinalizing() throws Exception {
        doAnswer(call -> { error.get().onEvent(mock(ErrorEvent.class)); return null; })
                .when(recorder).stop(any(Continuation.class));
        stop(true); drain();
        assertFalse(target.exists()); verify(recorder).release();
        verify(publisher, never()).getPipeline();
    }
    @Test public void closingSessionStopsRetiredRecordingWithoutMatchingParticipant() throws Exception {
        @SuppressWarnings("unchecked")
        Set<Object> tracked = (Set<Object>) ReflectionTestUtils.getField(service, "continuousRecordings");
        tracked.add(active);
        RecorderEndpoint currentRecorder = mock(RecorderEndpoint.class);
        when(publisher.disconnectEvidenceRecorder(currentRecorder)).thenReturn(CompletableFuture.completedFuture(null));
        Constructor<?> constructor = active.getClass().getDeclaredConstructors()[0];
        constructor.setAccessible(true);
        Object current = constructor.newInstance(currentRecorder, publisher, source, 1L,
                session, "local-test", 2, "current", 2L);
        tracked.add(current);
        @SuppressWarnings("unchecked")
        Map<String, Object> currentByUser = (Map<String, Object>) ReflectionTestUtils.getField(service, "activeEvidenceRecordings");
        currentByUser.put("local-test:user:2", current);
        RecorderEndpoint otherRecorder = mock(RecorderEndpoint.class);
        Session otherSession = mock(Session.class);
        tracked.add(constructor.newInstance(otherRecorder, publisher, source, 1L,
                otherSession, "other-room", 2, "other", 2L));

        service.stopAllForSession(session);
        drain();

        verify(publisher).disconnectEvidenceRecorder(recorder);
        verify(recorder).stop(any(Continuation.class));
        verify(recorder).release();
        verify(publisher).finishEvidenceRecorder(recorder);
        verify(currentRecorder).stop(any(Continuation.class));
        verify(currentRecorder).release();
        verify(otherRecorder, never()).stop(any(Continuation.class));
        assertFalse(currentByUser.containsKey("local-test:user:2"));
        assertFalse(tracked.contains(active));
        assertFalse(tracked.contains(current));
        assertEquals("session-closing", service.start(session, null));
        ReflectionTestUtils.invokeMethod(service, "startNextContinuousSegment", active);
        verify(publisher, never()).getPipeline();
    }
    @Test public void disconnectTimeoutCannotStartStopOrRelease() throws Exception {
        CompletableFuture<Void> disconnect = new CompletableFuture<>();
        when(publisher.disconnectEvidenceRecorder(recorder)).thenReturn(disconnect);
        stop(false); drain();
        verify(recorder, never()).stop(any(Continuation.class)); verify(recorder, never()).release();
        disconnect.complete(null); drain();
        verify(recorder).stop(any(Continuation.class)); verify(recorder).release();
    }
}
