package io.github.ifnesi.kafcacheql.sync;

import io.github.ifnesi.kafcacheql.cache.CacheStore;
import io.github.ifnesi.kafcacheql.config.ConfigErrors;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.Channels;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.sql.SQLException;
import java.time.Duration;
import java.util.Map;
import java.util.Properties;
import java.util.TreeMap;
import java.util.UUID;

/** One channel and a lifetime shared lease; the gate serializes inspection and exclusive/shared handoff. */
final class CacheUsers implements AutoCloseable {
    private static final Duration GATE_TIMEOUT = Duration.ofSeconds(5);
    private static final long GATE = 0, USERS = 1;
    private final FileChannel channel;
    private final FileLock users;
    private final JvmUse jvm;

    private CacheUsers(FileChannel channel, FileLock users, JvmUse jvm) {
        this.channel = channel; this.users = users; this.jvm = jvm;
    }

    /** Reserve before touching .users: even a refused copy must never open and close another descriptor.
     * JDK properties and their atomic operations are shared across classloaders. Only strings are stored,
     * so the marker cannot retain a driver's loader; the token makes cleanup specific to its owner.
     */
    private record JvmUse(Properties registry, String key, String token) implements AutoCloseable {
        static JvmUse acquire(Path cache) throws SQLException {
            var use = new JvmUse(System.getProperties(), "io.github.ifnesi.kafcacheql.cache.users:" + cache, UUID.randomUUID().toString());
            if (use.registry.putIfAbsent(use.key, use.token) != null)
                throw ConfigErrors.problem("Another copy of the KafCacheQL driver in this program already has " + cache
                        + " open; load the driver once, or use a different cache.path");
            return use;
        }
        @Override public void close() { registry.remove(key, token); }
    }

    static CacheUsers acquire(Path cache, Map<String, String> digests) throws SQLException {
        Path file = Path.of(cache + ".users");
        var jvm = JvmUse.acquire(cache);
        FileChannel channel = null;
        try {
            CacheStore.ownerOnlyFile(file);
            channel = FileChannel.open(file, StandardOpenOption.READ, StandardOpenOption.WRITE);
            try (var gate = gate(channel, cache)) {
                try (var exclusive = channel.tryLock(USERS, 1, false)) {
                    if (exclusive != null) {
                        var properties = new Properties(); properties.putAll(digests);
                        var bytes = new ByteArrayOutputStream();
                        properties.store(bytes, null);
                        channel.position(0); channel.truncate(0);
                        var buffer = ByteBuffer.wrap(bytes.toByteArray());
                        while (buffer.hasRemaining()) channel.write(buffer);
                        channel.force(true);
                    } else {
                        var properties = new Properties();
                        channel.position(0);
                        // Do not close this adapter: it is the context's one channel for locks and data.
                        properties.load(Channels.newInputStream(channel));
                        var stored = new TreeMap<String, String>();
                        properties.forEach((name, digest) -> stored.put((String) name, (String) digest));
                        var differences = CacheSettings.differences(stored, digests);
                        if (!differences.isEmpty()) throw ConfigErrors.problem("Can't open cache " + cache
                                + ": another program has this cache open with different settings: " + String.join(", ", differences));
                    }
                }
                FileLock shared;
                try { shared = channel.tryLock(USERS, 1, true); }
                catch (IOException | UnsupportedOperationException e) {
                    throw ConfigErrors.problem("The cache " + cache + " needs shared file locks, which aren't supported here", e);
                }
                if (shared == null || !shared.isShared()) {
                    if (shared != null) shared.release();
                    throw ConfigErrors.problem("The cache " + cache + " needs shared file locks, which aren't supported here");
                }
                return new CacheUsers(channel, shared, jvm);
            }
        } catch (IOException e) {
            var failure = ConfigErrors.problem("Opening the cache users file " + file + " failed: " + ConfigErrors.detail(e), e);
            closeFailed(channel, failure); jvm.close(); throw failure;
        } catch (SQLException | RuntimeException | Error e) {
            closeFailed(channel, e); jvm.close(); throw e;
        }
    }

    private static FileLock gate(FileChannel channel, Path cache) throws SQLException, IOException {
        try (var wait = new Execution(GATE_TIMEOUT)) {
            while (true) {
                try { wait.check(); }
                catch (java.sql.SQLTimeoutException e) {
                    throw ConfigErrors.problem("Timed out waiting to check the settings of cache " + cache
                            + "; another program is holding its opening gate", e);
                }
                FileLock gate = channel.tryLock(GATE, 1, false);
                if (gate != null) return gate;
                try { Thread.sleep(20); }
                catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new SQLException(ConfigErrors.sentence("Interrupted while checking cache settings"), "57014", e);
                }
            }
        }
    }

    private static void closeFailed(FileChannel channel, Throwable failure) {
        if (channel != null) try { channel.close(); } catch (IOException close) { failure.addSuppressed(close); }
    }

    @Override public void close() throws SQLException {
        try (channel) { users.release(); }
        catch (IOException e) { throw ConfigErrors.problem("Closing the cache users lease failed: " + ConfigErrors.detail(e), e); }
        finally { jvm.close(); }
    }
}
