package io.openvidu.server.recording.service;

import static org.junit.Assert.*;
import static org.mockito.Mockito.*;
import java.io.File;
import java.lang.reflect.Constructor;
import java.util.*;
import java.util.concurrent.*;
import org.junit.*;
import org.kurento.client.*;
import org.springframework.test.util.ReflectionTestUtils;
import io.openvidu.server.core.*;
import io.openvidu.server.config.OpenviduConfig;
import io.openvidu.server.cdr.CallDetailRecord;
import io.openvidu.server.kurento.core.*;
import io.openvidu.server.kurento.endpoint.*;
import io.openvidu.server.kurento.kms.Kms;
import io.openvidu.java.client.OpenViduRole;

/** Opt-in: local KMS on 18890, shared /tmp/mafia-recorder-integration directory. */
public class EvidenceRecorderKurentoIntegrationTest {
    private final String runId = Long.toString(System.currentTimeMillis());
    @Test public void recordingAndConcurrentTeardown() throws Exception {
        Assume.assumeTrue(Boolean.getBoolean("localRecorderIntegration"));
        KurentoClient client = KurentoClient.create("ws://127.0.0.1:18890/kurento");
        EvidenceRecordingService service = new EvidenceRecordingService(3000);
        try {
            for (int mode=0; mode<3; mode++) {
                for (int round=0; round<3; round++) runRound(client, service, mode, round);
            }
        } finally {
            for (String field : new String[]{"evidenceKurentoExecutor", "evidenceStopScheduler"}) {
                ExecutorService executor = (ExecutorService)ReflectionTestUtils.getField(service, field);
                executor.shutdownNow(); executor.awaitTermination(5, TimeUnit.SECONDS);
            }
            client.destroy();
        }
    }

    private void runRound(KurentoClient client, EvidenceRecordingService service, int mode, int round) throws Exception {
        MediaPipeline pipeline = client.createMediaPipeline();
        OpenviduConfig config = mock(OpenviduConfig.class);
        KurentoSession session = new KurentoSession(new Session("local-integration", null, config, null), mock(Kms.class), null, null);
        ReflectionTestUtils.setField(session, "pipeline", pipeline);
        ReflectionTestUtils.setField(session, "pipelineLatch", new CountDownLatch(0));
        List<PublisherEndpoint> publishers = new ArrayList<>();
        List<KurentoParticipant> participants = new ArrayList<>();
        List<Object> recordings = new ArrayList<>();
        List<File> files = new ArrayList<>();
        List<File> targets = new ArrayList<>();
        List<PlayerEndpoint> players = new ArrayList<>();
        Constructor<?> constructor = Class.forName(EvidenceRecordingService.class.getName()+"$ActiveEvidenceRecording")
                .getDeclaredConstructors()[0];
        constructor.setAccessible(true);
        for (int i=0; i<4; i++) {
            Token token = mock(Token.class); when(token.getRole()).thenReturn(OpenViduRole.SUBSCRIBER);
            Participant base = new Participant("test", "private"+i, "public"+i, "local-integration", "unique",
                    token, "", null, "test", EndpointType.WEBRTC_ENDPOINT, null);
            KurentoParticipantEndpointConfig endpointConfig = mock(KurentoParticipantEndpointConfig.class);
            when(endpointConfig.getCdr()).thenReturn(mock(CallDetailRecord.class));
            KurentoParticipant owner = new KurentoParticipant(base, session, endpointConfig, config, null);
            PassThrough branch = new PassThrough.Builder(pipeline).build();
            PublisherEndpoint publisher = new PublisherEndpoint(EndpointType.WEBRTC_ENDPOINT, owner, "test"+i, pipeline, config, branch);
            ReflectionTestUtils.setField(publisher, "connected", true);
            session.registerEvidencePublisher(publisher);
            File file = new File("/tmp/mafia-recorder-integration/active-"+runId+"-"+mode+"-"+round+"-"+i+".webm");
            File target = new File(file.getParent(), "final-"+runId+"-"+mode+"-"+round+"-"+i+".webm");
            RecorderEndpoint recorder = new RecorderEndpoint.Builder(pipeline, "file://"+file.getPath())
                    .withMediaProfile(MediaProfileSpecType.WEBM_AUDIO_ONLY).build();
            publisher.connectEvidenceRecorder(recorder);
            PlayerEndpoint player = new PlayerEndpoint.Builder(pipeline, "file:///tmp/mafia-recorder-integration/input.wav").build();
            player.connect(branch, MediaType.AUDIO);
            recorder.record(); player.play();
            publishers.add(publisher); participants.add(owner); files.add(file); targets.add(target); players.add(player);
            recordings.add(constructor.newInstance(recorder, publisher, file, 1L, "local-integration", i+1, "public"+i, 1L));
        }
        Thread.sleep(3000);
        List<CompletableFuture<Void>> tasks = new ArrayList<>();
        for (int i=0; i<4; i++) {
            final int index=i;
            tasks.add(CompletableFuture.runAsync(() -> ReflectionTestUtils.invokeMethod(service, "stopRecorder",
                    recordings.get(index), targets.get(index), "integration", false)));
            if (mode == 1) tasks.add(CompletableFuture.runAsync(() -> ReflectionTestUtils.invokeMethod(participants.get(index),
                    "releasePublisherMedia", publishers.get(index))));
        }
        if (mode == 2) tasks.add(CompletableFuture.runAsync(() -> session.close(null)));
        CompletableFuture.allOf(tasks.toArray(new CompletableFuture[0])).get(15, TimeUnit.SECONDS);
        for (int i=0; i<4; i++) publishers.get(i).closeEvidenceRecorders().get(10, TimeUnit.SECONDS);
        // Disconnect completions enqueue service stop work; drain after those callbacks have run.
        Thread.sleep(1000);
        ((ExecutorService)ReflectionTestUtils.getField(service,"evidenceKurentoExecutor")).submit(() -> {}).get(15,TimeUnit.SECONDS);
        if (mode != 2) session.close(null);
        Thread.sleep(1000);
        for (int i=0; i<4; i++) {
            File output = targets.get(i).exists() ? targets.get(i) : files.get(i);
            assertTrue("Recording missing/empty: "+output, output.length()>1024);
            if (mode == 0) assertTrue("Normal stop did not finalize", targets.get(i).exists());
            Process decode = new ProcessBuilder("ffmpeg", "-v", "error", "-xerror", "-i", output.getPath(), "-f", "null", "-")
                    .redirectErrorStream(true).redirectOutput(new File(output.getPath()+".decode.log")).start();
            assertTrue(decode.waitFor(10,TimeUnit.SECONDS)); assertEquals("Decode failed: "+output,0,decode.exitValue());
        }
        assertTrue("Pipeline leaked", client.getServerManager().getPipelines().isEmpty());
    }
}
