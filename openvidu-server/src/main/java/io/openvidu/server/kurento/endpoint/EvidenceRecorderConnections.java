package io.openvidu.server.kurento.endpoint;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import org.kurento.client.Continuation;
import org.kurento.client.MediaElement;
import org.kurento.client.MediaType;
import org.kurento.client.RecorderEndpoint;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Keeps native recorder stop/release behind an acknowledged input disconnect. */
public final class EvidenceRecorderConnections {
    private static final Logger log = LoggerFactory.getLogger(EvidenceRecorderConnections.class);
    private static final ScheduledExecutorService RETRIES = Executors.newSingleThreadScheduledExecutor(task -> {
        Thread thread = new Thread(task, "EvidenceDisconnectRetry");
        thread.setDaemon(true);
        return thread;
    });
    private final ScheduledExecutorService scheduler;
    private final long retryMs;
    private final Map<RecorderEndpoint, Connection> connections = new HashMap<>();
    private boolean closing;

    public EvidenceRecorderConnections() { this(RETRIES, 15000); }
    EvidenceRecorderConnections(ScheduledExecutorService scheduler, long retryMs) {
        this.scheduler = scheduler;
        this.retryMs = retryMs;
    }

    public synchronized void connect(MediaElement source, RecorderEndpoint recorder) {
        if (closing) throw new IllegalStateException("Evidence publisher is closing");
        Connection connection = new Connection(source, recorder);
        if (connections.putIfAbsent(recorder, connection) != null) throw new IllegalStateException("Recorder already connected");
        // Retain ownership even if the connect RPC fails: native completion is uncertain.
        source.connect(recorder, MediaType.AUDIO);
    }

    public CompletableFuture<Void> disconnect(RecorderEndpoint recorder) {
        Connection connection;
        boolean start;
        synchronized (this) {
            connection = connections.get(recorder);
            if (connection == null) return CompletableFuture.completedFuture(null);
            start = !connection.started;
            connection.started = true;
        }
        if (start) connection.attempt();
        return connection.detached;
    }

    public CompletableFuture<Void> close() {
        ArrayList<RecorderEndpoint> recorders;
        synchronized (this) {
            closing = true;
            recorders = new ArrayList<>(connections.keySet());
        }
        return CompletableFuture.allOf(recorders.stream()
                .map(this::disconnect).toArray(CompletableFuture[]::new));
    }

    public synchronized CompletableFuture<Void> finished() {
        return CompletableFuture.allOf(connections.values().stream()
                .map(connection -> connection.finished).toArray(CompletableFuture[]::new));
    }

    public void finish(RecorderEndpoint recorder) {
        Connection connection;
        synchronized (this) { connection = connections.remove(recorder); }
        if (connection != null) connection.finished.complete(null);
    }

    private final class Connection {
        final MediaElement source;
        final RecorderEndpoint recorder;
        final CompletableFuture<Void> detached = new CompletableFuture<>();
        final CompletableFuture<Void> finished = new CompletableFuture<>();
        boolean started;
        ScheduledFuture<?> retry;
        Connection(MediaElement source, RecorderEndpoint recorder) { this.source = source; this.recorder = recorder; }

        void attempt() {
            synchronized (EvidenceRecorderConnections.this) {
                if (detached.isDone()) return;
                retry = scheduler.schedule(() -> {
                    log.warn("Evidence disconnect unconfirmed for recorder {}; deferring release and retrying", recorder.getId());
                    attempt();
                }, retryMs, TimeUnit.MILLISECONDS);
            }
            try {
                source.disconnect(recorder, MediaType.AUDIO, new Continuation<Void>() {
                    @Override public void onSuccess(Void result) { complete(); }
                    @Override public void onError(Throwable error) {
                        if (isGone(error)) complete();
                        else log.warn("Evidence disconnect failed for recorder {}; release remains deferred", recorder.getId(), error);
                    }
                });
            } catch (RuntimeException error) {
                if (isGone(error)) complete();
                else log.warn("Evidence disconnect submission failed; release remains deferred", error);
            }
        }

        void complete() {
            synchronized (EvidenceRecorderConnections.this) {
                if (detached.isDone()) return;
                if (retry != null) retry.cancel(false);
            }
            detached.complete(null);
        }
    }

    private static boolean isGone(Throwable error) {
        for (Throwable current = error; current != null; current = current.getCause()) {
            if (current.getMessage() != null && current.getMessage().contains("MEDIA_OBJECT_NOT_FOUND")) return true;
        }
        return false;
    }
}
