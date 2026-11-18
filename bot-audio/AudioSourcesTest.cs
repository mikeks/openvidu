using System.Text.Json;
namespace BotAudio;
public static class AudioSourcesTest
{
    static void Check(bool value,string message) { if(!value) throw new Exception(message); }
    sealed class Callbacks : HttpMessageHandler
    {
        public readonly List<int> Sources = new();
        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request,CancellationToken token)
        {
            using var json=JsonDocument.Parse(await request.Content!.ReadAsStringAsync(token));
            int id=json.RootElement.GetProperty("assignment").GetProperty("sourceId").GetInt32();
            Check(request.RequestUri!.Host==(id==1 ? "prod.invalid" : "test.invalid"),"actual callback destination");
            Check(request.Headers.GetValues(AudioSources.KeyHeader).Single()==new string(id==1?'a':'b',64),"actual callback key");
            Sources.Add(id);
            return new(System.Net.HttpStatusCode.OK) { Content=new StringContent("{\"accepted\":true}") };
        }
    }
    public static void Run()
    {
        string prodKey=new('a',64),testKey=new('b',64);
        var json=JsonSerializer.Serialize(new[] {
            new AudioSources.Source(1,prodKey,"https://prod.invalid/snapshot","https://prod.invalid/result"),
            new AudioSources.Source(2,testKey,"https://test.invalid/snapshot","https://test.invalid/result") });
        var sources=AudioSources.Parse(json);
        var a=new ListeningAssignment("MafiaRoom1",1,"state-1","connection","explicit-end","vad-only","ru-RU",SourceId:1);
        var result=new SpeechResult(Guid.NewGuid().ToString("N"),a,1,"deadline","unavailable",0,0,null,"not-requested");
        using var prod=sources.ResultRequest(result);
        using var test=sources.ResultRequest(result with { Assignment=a with { SourceId=2 } });
        Check(prod.RequestUri!.Host=="prod.invalid" && test.RequestUri!.Host=="test.invalid","route by trusted source, not room/user IDs");
        Check(prod.Headers.GetValues(AudioSources.KeyHeader).Single()==prodKey && test.Headers.GetValues(AudioSources.KeyHeader).Single()==testKey,"source callback credentials");
        Check(!sources.Accepts(0) && !sources.Accepts(3),"unknown or legacy source fails closed");
        bool rejected=false;try{using var bad=sources.ResultRequest(result with { Assignment=a with { SourceId=3 } });}catch(InvalidDataException){rejected=true;}
        Check(rejected,"unknown source cannot fall back to legacy URL");
        foreach(string invalid in new[]{"[]",json.Replace(testKey,prodKey),json.Replace("https://test","http://test")}) {
            rejected=false;try{AudioSources.Parse(invalid);}catch(InvalidDataException){rejected=true;}Check(rejected,"invalid configuration rejected");
        }
        var roundTrip=JsonSerializer.Deserialize<SpeechResult>(JsonSerializer.Serialize(result))!;
        Check(roundTrip.Assignment.SourceId==1,"source survives result serialization");
        string file=Path.GetTempFileName();
        string? oldFile=Environment.GetEnvironmentVariable("BOT_AUDIO_SOURCES_FILE");
        try {
            File.WriteAllText(file,json);
            Environment.SetEnvironmentVariable("BOT_AUDIO_SOURCES_FILE",file);
            var handler=new Callbacks();using var delivery=new SpeechDelivery(handler);
            delivery.StartAsync(CancellationToken.None).GetAwaiter().GetResult();
            Check(delivery.Submit(new(result,Array.Empty<byte>(),Array.Empty<AudioRange>())),"production enqueued");
            Check(delivery.Submit(new(result with { Assignment=a with { SourceId=2 } },Array.Empty<byte>(),Array.Empty<AudioRange>())),"test enqueued");
            Check(!delivery.Submit(new(result with { Assignment=a with { SourceId=3 } },Array.Empty<byte>(),Array.Empty<AudioRange>())),"unknown source rejected before transcription");
            for(int n=0;n<100 && Interlocked.Read(ref delivery.Delivered)<2;n++) Thread.Sleep(20);
            delivery.StopAsync(CancellationToken.None).GetAwaiter().GetResult();
            Check(delivery.Delivered==2 && handler.Sources.SequenceEqual(new[]{1,2}),"both sources delivered to their own API");
        } finally { Environment.SetEnvironmentVariable("BOT_AUDIO_SOURCES_FILE",oldFile);File.Delete(file); }
        Console.WriteLine("PASS: source-scoped callback routing, keys, identity and fail-closed configuration.");
    }
}
