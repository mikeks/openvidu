import io.openvidu.server.rest.*;
import io.openvidu.server.core.*;
import io.openvidu.java.client.SessionProperties;
import io.openvidu.server.recording.service.RecordingManager;
import java.util.*;
import java.lang.reflect.*;
import static org.mockito.Mockito.*;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.web.server.ResponseStatusException;

public class SessionOwnershipTest {
    static void set(Object o,String field,Object value)throws Exception {
        Field f=SessionRestController.class.getDeclaredField(field);f.setAccessible(true);f.set(o,value);
    }
    static void check(boolean ok,String message){if(!ok)throw new AssertionError(message);}
    static void forbidden(Runnable action){try{action.run();throw new AssertionError("foreign ownership allowed");}
        catch(ResponseStatusException e){check(e.getStatus().value()==403,"must forbid");}}
    public static void main(String[] args)throws Exception {
        String prod="a".repeat(64),debug="b".repeat(64);
        BotAudioSources sources=BotAudioSources.parse("[{\"sourceId\":1,\"key\":\""+prod+"\",\"snapshotUrl\":\"https://prod/s\",\"resultUrl\":\"https://prod/r\"},"
            +"{\"sourceId\":2,\"key\":\""+debug+"\",\"snapshotUrl\":\"https://test/s\",\"resultUrl\":\"https://test/r\"}]");
        Session owned=new Session("debug-room",new SessionProperties.Builder().build(),null,null);
        owned.setOwnerSourceId(2);
        check(new Session(owned).getOwnerSourceId()==2,"ownership survives active-session conversion");
        Session legacy=new Session("legacy",new SessionProperties.Builder().build(),null,null);
        check(legacy.getOwnerSourceId()==1,"legacy production ownership");
        SessionManager manager=mock(SessionManager.class);
        when(manager.getSessionWithNotActive("debug-room")).thenReturn(owned);
        when(manager.getSession("debug-room")).thenReturn(owned);
        when(manager.getSessionWithNotActive("legacy")).thenReturn(legacy);
        when(manager.getSession("legacy")).thenReturn(legacy);
        Session newProductionRoom=new Session("prod-new",new SessionProperties.Builder().customSessionId("prod-new").build(),null,mock(RecordingManager.class));
        when(manager.storeSessionNotActive(eq("prod-new"),any(),eq(1))).thenReturn(newProductionRoom);
        SessionRestController controller=new SessionRestController() {
            protected SessionProperties.Builder getSessionPropertiesFromParams(Map<?,?> p) {
                return new SessionProperties.Builder().customSessionId((String)p.get("customSessionId"));
            }
        };
        MockHttpServletRequest request=new MockHttpServletRequest();
        set(controller,"sessionManager",manager);set(controller,"sessionSources",sources);set(controller,"sourceRequest",request);
        forbidden(()->controller.closeSession("debug-room"));
        forbidden(()->controller.initializeSession(Map.of("customSessionId","debug-room")));
        forbidden(()->controller.closeConnection("debug-room","connection"));
        verify(manager,never()).closeSession(anyString(),any());
        request.addHeader(BotAudioSources.KEY_HEADER,prod);
        forbidden(()->controller.closeSession("debug-room"));
        request.removeHeader(BotAudioSources.KEY_HEADER);request.addHeader(BotAudioSources.KEY_HEADER,"c".repeat(64));
        forbidden(()->controller.closeSession("debug-room"));
        request.removeHeader(BotAudioSources.KEY_HEADER);request.addHeader(BotAudioSources.KEY_HEADER,debug);
        forbidden(()->controller.closeSession("legacy"));
        check(controller.initializeSession(Map.of("customSessionId","debug-room")).getStatusCodeValue()==409,"owner can reuse existing room");
        check(controller.closeSession("debug-room").getStatusCodeValue()==204,"owner can close own room");
        verify(manager).closeSession(eq("debug-room"),any());
        request.removeHeader(BotAudioSources.KEY_HEADER);
        check(controller.closeSession("legacy").getStatusCodeValue()==204,"legacy production can close its room");
        check(controller.initializeSession(Map.of("customSessionId","prod-new")).getStatusCodeValue()==200,"production can create a room");
        verify(manager).storeSessionNotActive(eq("prod-new"),any(),eq(1));
        System.out.println("PASS session ownership: legacy, source keys, conflicting create, foreign deletion and active conversion");
    }
}
