import io.openvidu.server.rest.BotAudioTapController;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.*;
public class BotAudioHttpBindingTest {
    public static void main(String[] args)throws Exception {
        BotAudioTapController controller=new BotAudioTapController();
        try {
            var mvc=MockMvcBuilders.standaloneSetup(controller).build();
            String path="/openvidu/api/bot-audio/"+"a".repeat(32);
            int renew=mvc.perform(put(path).contentType("application/json").content("{\"sessionId\":\"room\",\"connectionId\":\"human\",\"streamId\":\"stream\",\"port\":58000}")).andReturn().getResponse().getStatus();
            if(renew!=503)throw new AssertionError("Expected disabled controller, got "+renew);
            int remove=mvc.perform(delete(path)).andReturn().getResponse().getStatus();
            if(remove!=204)throw new AssertionError("Expected idempotent removal, got "+remove);
            System.out.println("PASS real HTTP path binding for audio tap PUT and DELETE without compiler parameter metadata");
        } finally {controller.stop();}
    }
}
