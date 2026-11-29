package io.github.ifnesi.kafcacheql.sync;

import io.github.ifnesi.kafcacheql.config.DriverConfig;
import io.github.ifnesi.kafcacheql.config.Format;
import io.github.ifnesi.kafcacheql.config.TransformSettings;
import io.github.ifnesi.kafcacheql.schema.AvroJsonConverter;
import io.github.ifnesi.kafcacheql.transform.RecordTransforms;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;
import java.util.TreeSet;

/** The same normalized cache-shaping settings for local comparison and the cross-process lease. */
final class CacheSettings {
    private CacheSettings() {}
    private record Transform(TransformSettings settings, String secret) {}

    static Map<String, Object> values(DriverConfig config) {
        var values = new TreeMap<String, Object>();
        values.put("cache.max.bytes", config.cacheMaxBytes());
        values.put("cache.retention.hours", config.cacheRetentionHours());
        values.put("decoder_version", AvroJsonConverter.VERSION);
        config.topics().forEach((name, topic) -> {
            String prefix = "topic." + name + ".";
            topic.mode().ifPresent(mode -> values.put(prefix + "mode", mode));
            topic.keyFormat().filter(format -> format != Format.AUTO).ifPresent(format -> values.put(prefix + "key.format", format));
            topic.valueFormat().filter(format -> format != Format.AUTO).ifPresent(format -> values.put(prefix + "value.format", format));
            if (topic.transforms().enabled()) values.put(prefix + "transform",
                    new Transform(topic.transforms(), config.maskSecret().orElseThrow()));
        });
        return values;
    }

    static Map<String, String> digests(DriverConfig config, RecordTransforms transforms) {
        var values = values(config);
        config.topics().forEach((name, topic) -> {
            if (topic.transforms().enabled()) values.put("topic." + name + ".transform",
                    transforms.settings(name, topic).transformFingerprint());
        });
        var digests = new TreeMap<String, String>();
        try {
            var sha = MessageDigest.getInstance("SHA-256");
            values.forEach((name, value) -> digests.put(name,
                    HexFormat.of().formatHex(sha.digest(value.toString().getBytes(StandardCharsets.UTF_8)))));
        } catch (NoSuchAlgorithmException impossible) { throw new AssertionError(impossible); }
        return digests;
    }

    static List<String> differences(Map<String, ?> a, Map<String, ?> b) {
        var names = new TreeSet<>(a.keySet()); names.addAll(b.keySet());
        return names.stream().filter(name -> !Objects.equals(a.get(name), b.get(name))).toList();
    }
}
