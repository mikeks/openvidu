import io.openvidu.server.rest.BotAudioTapController;
import io.openvidu.server.core.*;
import java.util.*;
import java.lang.reflect.*;
public class BotAudioSelectionTest {
    static long revision=0;
    static BotAudioTapController.Assignment assignment(String room,String connection,int user) {
        BotAudioTapController.Assignment a=new BotAudioTapController.Assignment();
        a.sessionId=room;a.connectionId=connection;a.userId=user;a.analysisId="state-1";
        a.mode="explicit-end";a.sttMode="dry-run";a.language="en-US";a.pauseSeconds=3;a.expiresAt=Long.MAX_VALUE;
        return a;
    }
    static org.springframework.http.ResponseEntity<?> select(BotAudioTapController c,List<BotAudioTapController.Assignment> assignments) {
        BotAudioTapController.Selection s=new BotAudioTapController.Selection();s.revision=++revision;s.assignments=assignments;return c.selectRooms(s);
    }
    static class Room extends Session {
        final Map<String,Participant> people=new HashMap<>();
        Room(String id) {super(id,null,null,null);}
        public Participant getParticipantByPublicId(String id) {return people.get(id);}
        public Set<Participant> getParticipants() {return new HashSet<>(people.values());}
    }
    static class Publisher extends Participant {
        boolean publishing=true, spectator=false;
        int user=42;
        long created=1;
        Publisher(String id) {super(null,null,id,null,null,null,null,null,null,null,null);}
        public String getServerMetadata() {return "{\"pid\":"+user+",\"spec\":"+spectator+"}";}
        public Token getToken() {return new Token(null,null,null,null) {public Long getCreatedAt(){return created;}};}
        public boolean isStreaming() {return publishing;}
        public String getPublisherStreamId() {return "stream-"+getParticipantPublicId();}
    }
    static void check(boolean ok,String message) {if(!ok)throw new AssertionError(message);}
    static List<?> publishers(BotAudioTapController c) {return (List<?>)((Map<?,?>)c.publishers().getBody()).get("publishers");}
    public static void main(String[] args)throws Exception {
        Map<String,Room> rooms=new HashMap<>();Room r=new Room("room");Publisher human=new Publisher("human");
        r.people.put("human",human);Publisher other=new Publisher("not-selected");other.user=43;r.people.put("not-selected",other);rooms.put("room",r);
        BotAudioTapController c=new BotAudioTapController(){protected Session findSession(String id){return rooms.get(id);}};
        try {
            var a=assignment("room","human",42);
            check(select(c,List.of(a)).getStatusCodeValue()==503,"disabled by default");
            Field enabled=BotAudioTapController.class.getDeclaredField("enabled");enabled.setAccessible(true);enabled.set(c,true);
            check(publishers(c).isEmpty(),"default deny");
            select(c,List.of(a));check(publishers(c).size()==1,"only assigned human, not entire room");
            a.connectionId="unused-token";
            check(select(c,List.of(a)).getStatusCodeValue()==200 && publishers(c).size()==1,"unused AS token resolves by user ID");
            var resolved=(BotAudioTapController.Assignment)((Map<?,?>)publishers(c).get(0)).get("assignment");
            check(resolved.connectionId.equals("human") && a.connectionId.equals("unused-token"),"resolved copy preserves revision snapshot");
            Publisher newer=new Publisher("newer");newer.created=2;r.people.put("newer",newer);
            resolved=(BotAudioTapController.Assignment)((Map<?,?>)publishers(c).get(0)).get("assignment");
            check(resolved.connectionId.equals("newer"),"newest publishing connection wins reconnect overlap");
            newer.spectator=true;
            resolved=(BotAudioTapController.Assignment)((Map<?,?>)publishers(c).get(0)).get("assignment");
            check(resolved.connectionId.equals("human"),"spectator is never selected");
            r.people.remove("newer");
            human.publishing=false;check(publishers(c).isEmpty(),"unpublished is unavailable");human.publishing=true;
            var delayed=new BotAudioTapController.Selection();delayed.revision=revision-1;delayed.assignments=List.of();
            check(c.selectRooms(delayed).getStatusCodeValue()==409,"stale snapshot rejected");
            delayed.revision=revision;check(c.selectRooms(delayed).getStatusCodeValue()==409,"conflicting revision rejected");
            delayed.assignments=List.of(a);check(c.selectRooms(delayed).getStatusCodeValue()==200,"idempotent acknowledgement");
            var invalid=assignment("room","human",42);invalid.sttMode="other";
            check(select(c,List.of(invalid)).getStatusCodeValue()==400,"unknown recognition mode rejected");
            check(select(c,List.of(a,a)).getStatusCodeValue()==400,"duplicate assignment rejected");
            var expired=assignment("room","human",42);expired.expiresAt=1;select(c,List.of(expired));check(publishers(c).isEmpty(),"deadline fails closed");
            select(c,List.of());check(publishers(c).isEmpty(),"explicit finish removes publisher");
            rooms.remove("room");select(c,List.of(a));check(publishers(c).isEmpty(),"missing session safe");rooms.put("room",r);
            check(publishers(c).size()==1,"assignment survives late session creation");
            // Two AS instances may reuse every numeric identity but must own separate selections.
            Field sources=BotAudioTapController.class.getDeclaredField("sources");sources.setAccessible(true);
            String prodKey="a".repeat(64), testKey="b".repeat(64);
            String registry="[{\"sourceId\":1,\"key\":\""+prodKey+"\",\"snapshotUrl\":\"https://prod.invalid/snapshot\",\"resultUrl\":\"https://prod.invalid/result\"},"
                +"{\"sourceId\":2,\"key\":\""+testKey+"\",\"snapshotUrl\":\"https://test.invalid/snapshot\",\"resultUrl\":\"https://test.invalid/result\"}]";
            sources.set(c,io.openvidu.server.rest.BotAudioSources.parse(registry));
            // Remove legacy state to model a clean configured startup.
            Field selections=BotAudioTapController.class.getDeclaredField("selections");selections.setAccessible(true);((Map<?,?>)selections.get(c)).clear();
            var prod=new BotAudioTapController.Selection();prod.sourceId=1;prod.revision=1_000_000L;prod.assignments=List.of(assignment("room","human",42));
            var test=new BotAudioTapController.Selection();test.sourceId=2;test.revision=1L;test.assignments=List.of(assignment("room","human",42));
            check(c.selectRooms(prod,null).getStatusCodeValue()==403,"missing source key denied");
            check(c.selectRooms(prod,"c".repeat(64)).getStatusCodeValue()==403,"unknown source denied");
            check(c.selectRooms(prod,testKey).getStatusCodeValue()==400,"cannot impersonate another source");
            check(c.selectRooms(prod,prodKey).getStatusCodeValue()==200,"production selection accepted");
            check(c.selectRooms(test,testKey).getStatusCodeValue()==200,"low test revision independent of production");
            check(publishers(c).size()==2,"overlapping IDs are separate assignments");
            check(c.selectRooms(test,testKey).getStatusCodeValue()==200,"scoped retry idempotent");
            test.assignments=List.of();check(c.selectRooms(test,testKey).getStatusCodeValue()==409,"same revision different content denied");
            test.revision=2L;check(c.selectRooms(test,testKey).getStatusCodeValue()==200,"test clearing accepted");
            check(publishers(c).size()==1,"test clearing preserves production");
            test.revision=1L;check(c.selectRooms(test,testKey).getStatusCodeValue()==409,"stale within source denied");
            prod.revision++;prod.assignments=List.of();check(c.selectRooms(prod,prodKey).getStatusCodeValue()==200,"production clearing accepted");
            check(publishers(c).isEmpty(),"all cleared");
            String published=new com.google.gson.Gson().toJson(c.publishers().getBody());
            check(!published.contains(prodKey) && !published.contains("https://"),"registry secrets/endpoints never exposed");
            boolean duplicate=false;try{io.openvidu.server.rest.BotAudioSources.parse(registry.replace(testKey,prodKey));}catch(IllegalArgumentException e){duplicate=true;}
            check(duplicate,"duplicate source keys rejected");
            boolean insecure=false;try{io.openvidu.server.rest.BotAudioSources.parse(registry.replace("https://test","http://test"));}catch(IllegalArgumentException e){insecure=true;}
            check(insecure,"insecure callback rejected");
            System.out.println("PASS: source authentication, isolation, collisions, ordering, clearing and configuration validation.");
            System.out.println("PASS: user selection, modes, deadlines, revision ordering, idempotency and missing publishers.");
        }finally{c.stop();}
    }
}
