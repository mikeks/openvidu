using System.Text.Json;
using System.Text.RegularExpressions;
namespace BotAudio;

// Same read-only file is mounted into OpenVidu and the observer. Never log its contents.
public sealed class AudioSources
{
    public const string KeyHeader = "X-Mafia-AS-Key";
    public sealed record Source(int SourceId, string Key, string SnapshotUrl, string ResultUrl);
    readonly Dictionary<int,Source> sources;
    public bool Scoped => sources.Count>0;
    AudioSources(Dictionary<int,Source> sources) { this.sources=sources; }
    public static AudioSources Load()
    {
        string? file=Environment.GetEnvironmentVariable("BOT_AUDIO_SOURCES_FILE");
        return string.IsNullOrWhiteSpace(file) ? new(new()) : Parse(File.ReadAllText(file));
    }
    public static AudioSources Parse(string json)
    {
        var rows=JsonSerializer.Deserialize<Source[]>(json,new JsonSerializerOptions(JsonSerializerDefaults.Web));
        if(rows==null || rows.Length==0 || rows.Length>16) throw new InvalidDataException("Invalid source count");
        var map=new Dictionary<int,Source>(); var keys=new HashSet<string>(StringComparer.Ordinal);
        foreach(var s in rows) {
            if(s==null || s.SourceId<=0 || s.Key==null || !Regex.IsMatch(s.Key,"\\A[a-fA-F0-9]{64}\\z")
                || !Https(s.SnapshotUrl) || !Https(s.ResultUrl) || !keys.Add(s.Key) || !map.TryAdd(s.SourceId,s))
                throw new InvalidDataException("Invalid or duplicate audio source");
        }
        return new(map);
    }
    static bool Https(string? address) => Uri.TryCreate(address,UriKind.Absolute,out var uri)
        && uri.Scheme==Uri.UriSchemeHttps && !string.IsNullOrEmpty(uri.Host)
        && string.IsNullOrEmpty(uri.UserInfo) && string.IsNullOrEmpty(uri.Fragment);
    public bool Accepts(int sourceId) => Scoped ? sources.ContainsKey(sourceId) : sourceId==0;
    public HttpRequestMessage ResultRequest(SpeechResult result)
    {
        int id=result.Assignment.SourceId;
        if(!Accepts(id)) throw new InvalidDataException("Unknown audio source");
        string? address=Scoped ? sources[id].ResultUrl : Environment.GetEnvironmentVariable("BOT_AUDIO_RESULT_URL");
        if(!Https(address)) throw new InvalidOperationException("HTTPS callback required");
        var request=new HttpRequestMessage(HttpMethod.Post,address);
        request.Headers.Authorization=new System.Net.Http.Headers.AuthenticationHeaderValue("Bearer",
            Environment.GetEnvironmentVariable("BOT_AUDIO_OPENVIDU_SECRET"));
        if(Scoped) request.Headers.Add(KeyHeader,sources[id].Key);
        request.Content=JsonContent.Create(result);
        return request;
    }
}
