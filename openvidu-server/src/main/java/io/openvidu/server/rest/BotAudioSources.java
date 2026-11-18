package io.openvidu.server.rest;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.net.URI;
import java.util.*;

/** Trusted deployment configuration. Never serialize this registry in an API response. */
public final class BotAudioSources {
    public static final String KEY_HEADER = "X-Mafia-AS-Key";
    public static final class Source {
        public int sourceId;
        public String key, snapshotUrl, resultUrl;
    }
    private final Map<Integer,Source> sources = new LinkedHashMap<>();
    public static BotAudioSources load(String file) {
        if (file == null || file.isBlank()) return new BotAudioSources();
        try { return parse(Files.readString(Path.of(file))); }
        catch (Exception e) { throw new IllegalArgumentException("Invalid bot audio source configuration"); }
    }
    public static BotAudioSources parse(String json) {
        BotAudioSources registry = new BotAudioSources();
        Source[] rows = new com.google.gson.Gson().fromJson(json, Source[].class);
        if (rows == null || rows.length == 0 || rows.length > 16) throw new IllegalArgumentException("Invalid source count");
        Set<String> keys = new HashSet<>();
        for (Source s : rows) {
            if (s == null || s.sourceId <= 0 || s.key == null || !s.key.matches("[a-fA-F0-9]{64}")
                || !https(s.snapshotUrl) || !https(s.resultUrl)
                || registry.sources.containsKey(s.sourceId) || !keys.add(s.key))
                throw new IllegalArgumentException("Invalid or duplicate source");
            registry.sources.put(s.sourceId,s);
        }
        return registry;
    }
    private static boolean https(String value) {
        try { URI u = URI.create(value); return "https".equals(u.getScheme()) && u.getHost()!=null
            && u.getRawUserInfo()==null && u.getRawFragment()==null; }
        catch (Exception e) { return false; }
    }
    public boolean scoped() { return !sources.isEmpty(); }
    public Collection<Source> all() { return Collections.unmodifiableCollection(sources.values()); }
    public Source authenticate(String supplied) {
        if (supplied == null || supplied.length()!=64) return null;
        Source matched = null;
        for (Source s : sources.values())
            if (MessageDigest.isEqual(s.key.getBytes(StandardCharsets.UTF_8), supplied.getBytes(StandardCharsets.UTF_8))) matched=s;
        return matched;
    }
}
