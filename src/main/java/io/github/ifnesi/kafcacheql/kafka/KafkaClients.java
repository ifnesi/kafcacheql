package io.github.ifnesi.kafcacheql.kafka;

import static io.github.ifnesi.kafcacheql.config.ConfigErrors.sentence;
import static io.github.ifnesi.kafcacheql.util.ControlCharacters.escape;

import io.github.ifnesi.kafcacheql.config.DriverConfig;
import io.github.ifnesi.kafcacheql.config.ConfigErrors;
import io.github.ifnesi.kafcacheql.config.Mode;
import io.github.ifnesi.kafcacheql.config.DriverLoader;
import io.github.ifnesi.kafcacheql.config.Secrets;
import io.github.ifnesi.kafcacheql.sync.Execution;
import java.sql.SQLException;
import java.sql.SQLWarning;
import java.util.function.Consumer;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.stream.Collectors;
import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.ConfigEntry;
import org.apache.kafka.clients.admin.DescribeClusterOptions;
import org.apache.kafka.clients.admin.ListOffsetsOptions;
import org.apache.kafka.clients.admin.ListOffsetsResult;
import org.apache.kafka.clients.admin.ListTopicsOptions;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.common.IsolationLevel;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.errors.AuthorizationException;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;

/**
 * The cluster-wide side of a connection: one admin client and the cluster ID per distinct set of client
 * settings in this JVM, shared by every connection with those settings. Each caller takes a {@link Lease} and
 * closes it; the last closes the admin client. The admin client is thread-safe; it reads topic metadata and
 * offsets (ListOffsets with read_committed, which doesn't log the consumer's warnings about partitions it isn't
 * assigned). Fetching is the sync worker's, with a consumer of its own per cache (0006a).
 *
 * <p>Opening a pair talks to the cluster. It runs on a thread of its own, not the caller's: only callers asking
 * for that same pair wait for it, an unreachable cluster can't hold up the others, and an interrupted caller
 * gives up alone, without failing the others' wait. A pair every caller gave up on is closed once open.
 * Opening threads use the driver's class loader as their context class loader.
 */
public final class KafkaClients {

    /** Every client setting, as the clients get them, and the client.id base. */
    private record Key(Map<String, Object> consumer, Map<String, Object> admin, Map<String, Object> schemaRegistry,
                       String clientIdBase) {}

    /** A shared opening, with one reference reserved by each caller before it waits. */
    private static final class Entry {
        final CompletableFuture<KafkaClients> ready = new CompletableFuture<>();
        int leases;
    }

    private static final Map<Key, Entry> OPEN = new HashMap<>();
    private static final Duration CLOSE_TIMEOUT = Duration.ofSeconds(5);
    private static final int DEFAULT_OPEN_TIMEOUT_MS = 15_000;
    private static final ListOffsetsOptions READ_COMMITTED = new ListOffsetsOptions(IsolationLevel.READ_COMMITTED);
    /** SQLState for a failure talking to Kafka: "connection failure". */
    static final String KAFKA_FAILURE = "08006";

    private final String clientId;
    private final String clusterId;
    private final Admin admin;
    private final Map<String, Object> settingsForErrors;

    private KafkaClients(String clientId, String clusterId, Admin admin,
                         Map<String, Object> settingsForErrors) {
        this.clientId = clientId;
        this.clusterId = clusterId;
        this.admin = admin;
        this.settingsForErrors = settingsForErrors;
    }

    // ------------------------------------------------------------------ lifecycle

    /** One caller's use of a pair. Closing it more than once is harmless. */
    public static final class Lease implements AutoCloseable {
        private final Key key;
        private final Entry entry;
        private final KafkaClients clients;
        private boolean closed;

        private Lease(Key key, Entry entry, KafkaClients clients) {
            this.key = key;
            this.entry = entry;
            this.clients = clients;
        }

        public synchronized KafkaClients clients() {
            if (closed) {
                throw new IllegalStateException("the lease is closed");
            }
            return clients;
        }

        @Override
        public synchronized void close() {
            if (!closed) {
                closed = true;
                release(key, entry);
            }
        }
    }

    /** A lease on the pair for these settings, opening it (and reading the cluster ID) on first use. */
    public static Lease acquire(DriverConfig config) throws SQLException {
        return DriverLoader.call(() -> lease(config));
    }

    private static Lease lease(DriverConfig config) throws SQLException {
        if (config.offline()) {
            throw new IllegalStateException("offline connections use no Kafka clients");
        }
        ClientSettings settings = ClientSettings.of(config);
        Key key = new Key(settings.consumer(), settings.admin(), settings.schemaRegistry(), config.clientId());
        Entry entry;
        boolean opener;
        synchronized (OPEN) {
            entry = OPEN.get(key);
            opener = entry == null;
            if (opener) {
                entry = new Entry();
                OPEN.put(key, entry);
            }
            entry.leases++;
        }
        if (opener) {
            Entry opening = entry;
            Thread thread = Thread.ofVirtual().name("kafcacheql-open").unstarted(() -> {
                try {
                    opening.ready.complete(open(settings, config));
                } catch (SQLException | RuntimeException e) {
                    synchronized (OPEN) {
                        OPEN.remove(key, opening);
                    }
                    opening.ready.completeExceptionally(e);
                }
            });
            thread.setContextClassLoader(DriverLoader.LOADER);
            thread.start();
        }
        try {
            return new Lease(key, entry, entry.ready.get());
        } catch (InterruptedException e) {
            release(key, entry);
            Thread.currentThread().interrupt();
            throw new SQLException(sentence("Interrupted while opening the Kafka clients"), KAFKA_FAILURE, e);
        } catch (ExecutionException e) {
            release(key, entry);
            if (e.getCause() instanceof SQLException s) {
                throw s;
            }
            throw new SQLException(sentence("Opening the Kafka clients failed"), KAFKA_FAILURE, e.getCause());
        }
    }

    /** The last caller closes the admin, including an opening whose callers all gave up. */
    private static void release(Key key, Entry entry) {
        synchronized (OPEN) {
            if (--entry.leases > 0) {
                return;
            }
            OPEN.remove(key, entry);
        }
        entry.ready.thenAccept(clients -> closeQuietly(clients.admin, clients.clientId));
    }

    private static KafkaClients open(ClientSettings settings, DriverConfig config) throws SQLException {
        Map<String, Object> forErrors = new TreeMap<>(config.clientSettings());
        forErrors.putAll(settings.schemaRegistry());
        String clientId = ClientIds.reserve(config.clientId());
        Map<String, Object> adminSettings = new HashMap<>(settings.admin());
        adminSettings.put(CommonClientConfigs.CLIENT_ID_CONFIG, clientId + "-admin");
        Admin admin = null;
        try {
            admin = Admin.create(adminSettings);
            String configuredTimeout = config.clientSettings().get(AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG);
            int openingTimeout = configuredTimeout == null ? DEFAULT_OPEN_TIMEOUT_MS : Integer.parseInt(configuredTimeout.trim());
            String brokers = config.bootstrapServers().orElseThrow();
            String clusterId;
            try {
                clusterId = admin.describeCluster(new DescribeClusterOptions().timeoutMs(openingTimeout)).clusterId().get();
            } catch (ExecutionException e) {
                if (e.getCause() instanceof org.apache.kafka.common.errors.TimeoutException) {
                    String seconds = java.math.BigDecimal.valueOf(openingTimeout, 3).stripTrailingZeros().toPlainString();
                    throw new SQLException(sentence("Can't reach Kafka at " + brokers + ": timed out after " + seconds + " s."), KAFKA_FAILURE,
                            Secrets.sanitize(e.getCause(), forErrors));
                }
                throw sql("Reading the cluster ID from " + brokers, e.getCause(), forErrors);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw sql("Opening the Kafka connection", e, forErrors);
            }
            return new KafkaClients(clientId, clusterId, admin, forErrors);
        } catch (SQLException e) {
            closeQuietly(admin, clientId);
            throw e;
        } catch (RuntimeException e) {
            closeQuietly(admin, clientId);
            throw sql("Creating the Kafka clients", e, forErrors);
        }
    }

    private static void closeQuietly(Admin admin, String clientId) {
        try {
            if (admin != null) {
                admin.close(CLOSE_TIMEOUT);
            }
        } finally {
            ClientIds.release(clientId);
        }
    }

    public String clusterId() {
        return clusterId;
    }

    public boolean isValid(Execution execution) throws SQLException {
        return clusterId.equals(get(admin.describeCluster().clusterId(), "Checking the Kafka cluster", settingsForErrors, execution));
    }

    /** The client.id base this pair reserved; its admin client's client.id is this plus {@code -admin}. */
    public String clientId() {
        return clientId;
    }

    // ------------------------------------------------------------------ topic metadata

    /**
     * Every topic the principal may describe, Kafka's internal ones included: the connection's
     * topics.include and topics.exclude decide what to show.
     */
    public Set<String> listTopics() throws SQLException {
        return listTopics(null);
    }

    public Set<String> listTopics(Execution execution) throws SQLException {
        return get(admin.listTopics(new ListTopicsOptions().listInternal(true)).names(), "Listing topics",
                settingsForErrors, execution);
    }

    /** The topic, or empty when it doesn't exist. */
    public Optional<TopicInfo> describeTopic(String topic, DriverConfig config) throws SQLException {
        return describeTopic(topic, config, null);
    }

    public Optional<TopicInfo> describeTopic(String topic, DriverConfig config, Execution execution) throws SQLException {
        return topics(config).describe(topic, execution);
    }

    /** A connection's config cache, by topic ID. Descriptions remain live; callers use their own deadlines. */
    public Topics topics(DriverConfig config) { return new Topics(config); }

    public final class Topics {
        private final DriverConfig config;
        private final Map<Uuid, KafkaFuture<Map<String, String>>> configs = new ConcurrentHashMap<>();

        private Topics(DriverConfig config) { this.config = config; }

        public Optional<TopicInfo> describe(String topic, Execution execution) throws SQLException {
            Optional<TopicDescription> found = description(topic, execution);
            if (found.isEmpty()) return Optional.empty();
            TopicDescription description = found.get();
            KafkaFuture<Map<String, String>> lookup;
            try { lookup = configs.computeIfAbsent(description.topicId(), ignored -> topicConfigs(Set.of(topic)).get(topic)); }
            catch (RuntimeException e) { throw sql("Reading the configs of topic " + topic, e, settingsForErrors); }
            var future = lookup;
            // Share an in-flight lookup, but retain only successful results (even if its caller gave up).
            if (!lookup.isDone() || lookup.isCompletedExceptionally()) {
                future = lookup.whenComplete((ignored, failure) -> {
                    if (failure != null) configs.remove(description.topicId(), lookup);
                });
            }
            var values = readTopicConfig(topic, future, execution);
            return Optional.of(TopicInfo.resolve(topic, description.topicId(), description.partitions().size(), values, config));
        }
    }

    private Optional<TopicDescription> description(String topic, Execution execution) throws SQLException {
        try {
            return Optional.of(await(admin.describeTopics(List.of(topic)).allTopicNames(), execution).get(topic));
        } catch (ExecutionException e) {
            if (e.getCause() instanceof UnknownTopicOrPartitionException) return Optional.empty();
            throw sql("Describing topic " + topic, e.getCause(), settingsForErrors);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw sql("Describing topic " + topic, e, settingsForErrors);
        }
    }

    /** Metadata needs only modes, so uncached topics share one config request and need no descriptions. */
    public Map<String, Mode> topicModes(Set<String> topics, DriverConfig config) throws SQLException {
        var result = new HashMap<String, Mode>();
        if (!topics.isEmpty()) {
            Map<String, KafkaFuture<Map<String, String>>> futures;
            try { futures = topicConfigs(topics); }
            catch (RuntimeException e) { throw sql("Reading the configs of topics " + topics, e, settingsForErrors); }
            for (String topic : topics) {
                result.put(topic, TopicInfo.resolveMode(topic, readTopicConfig(topic, futures.get(topic), null), config));
            }
        }
        return result;
    }

    public record TopicMetadata(Mode mode, Integer partitions) {}

    /** Only the selected, uncached topics: send both batches before waiting on either. */
    public Map<String, TopicMetadata> topicMetadata(Set<String> topics, DriverConfig config, Execution execution,
                                                   Consumer<SQLWarning> warnings) throws SQLException {
        var result = new HashMap<String, TopicMetadata>();
        if (topics.isEmpty()) return result;
        Map<String, KafkaFuture<TopicDescription>> descriptions;
        Map<String, KafkaFuture<Map<String, String>>> configs;
        try {
            descriptions = topicDescriptions(topics);
            configs = topicConfigs(topics);
        } catch (RuntimeException failure) {
            metadataWarning(warnings, sql("Reading topic metadata", failure, settingsForErrors).getMessage());
            return result;
        }
        for (String topic : topics) {
            try {
                var description = get(descriptions.get(topic), "Describing topic " + topic, settingsForErrors, execution);
                var values = readTopicConfig(topic, configs.get(topic), execution);
                if (values.isEmpty()) metadataWarning(warnings, "The configs of topic " + topic + " can't be read (no DescribeConfigs permission)");
                result.put(topic, new TopicMetadata(TopicInfo.mode(topic, values, config).orElse(null), description.partitions().size()));
            } catch (SQLException failure) {
                if (execution != null) execution.check(); // Deadlines and cancellation still fail the statement.
                if (Thread.currentThread().isInterrupted()) throw failure;
                metadataWarning(warnings, failure.getMessage());
            }
        }
        return result;
    }

    private static void metadataWarning(Consumer<SQLWarning> warnings, String message) {
        warnings.accept(new SQLWarning(sentence(escape(message)), "01000"));
    }

    private Map<String, KafkaFuture<TopicDescription>> topicDescriptions(Set<String> topics) {
        return admin.describeTopics(topics).topicNameValues();
    }

    private Map<String, KafkaFuture<Map<String, String>>> topicConfigs(Set<String> topics) {
        var resources = topics.stream().map(topic -> new ConfigResource(ConfigResource.Type.TOPIC, topic)).toList();
        var result = new HashMap<String, KafkaFuture<Map<String, String>>>();
        admin.describeConfigs(resources).values().forEach((resource, future) -> result.put(resource.name(), future.thenApply(config ->
                config.entries().stream().filter(e -> e.value() != null)
                        .collect(Collectors.toUnmodifiableMap(ConfigEntry::name, ConfigEntry::value)))));
        return result;
    }

    private Optional<Map<String, String>> readTopicConfig(String topic, KafkaFuture<Map<String, String>> future,
                                                        Execution execution) throws SQLException {
        try { return Optional.of(await(future, execution)); }
        catch (ExecutionException e) {
            if (!(e.getCause() instanceof AuthorizationException)) {
                throw sql("Reading the configs of topic " + topic, e.getCause(), settingsForErrors);
            }
            return Optional.empty(); // TopicInfo's configured fallbacks.
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw sql("Reading the configs of topic " + topic, e, settingsForErrors);
        } catch (RuntimeException e) {
            throw sql("Reading the configs of topic " + topic, e, settingsForErrors);
        }
    }

    // ------------------------------------------------------------------ offsets

    public Map<Integer, Long> logStartOffsets(String topic, int partitions) throws SQLException {
        return logStartOffsets(topic, partitions, null);
    }

    public Map<Integer, Long> logStartOffsets(String topic, int partitions, Execution execution) throws SQLException {
        Map<Integer, Long> out = new TreeMap<>();
        list(topic, partitions, OffsetSpec.earliest(), "Reading the log start offsets of " + topic, execution)
                .forEach((p, info) -> out.put(p, info.offset()));
        return out;
    }

    /** Under read_committed these are the last stable offsets: an open transaction holds them back. */
    public EndOffsets endOffsets(String topic, int partitions) throws SQLException {
        return endOffsets(topic, partitions, null);
    }

    public EndOffsets endOffsets(String topic, int partitions, Execution execution) throws SQLException {
        long capturedAt = System.currentTimeMillis();
        Map<Integer, Long> out = new TreeMap<>();
        list(topic, partitions, OffsetSpec.latest(), "Reading the end offsets of " + topic, execution)
                .forEach((p, info) -> out.put(p, info.offset()));
        return new EndOffsets(out, capturedAt);
    }

    public record LagOffsets(Map<String, Integer> partitions, Map<TopicPartition, Long> ends,
                             Map<TopicPartition, Long> starts) {}

    /** Describe current partitions alongside the known partitions' ends; batch any newly discovered offsets. */
    public LagOffsets lagOffsets(Map<String, Map<Integer, Long>> cached, Execution execution) throws SQLException {
        if (cached.isEmpty()) return new LagOffsets(Map.of(), Map.of(), Map.of());
        try {
            var descriptions = topicDescriptions(cached.keySet());
            var query = new HashMap<TopicPartition, OffsetSpec>();
            cached.forEach((topic, offsets) -> offsets.keySet().forEach(p -> query.put(new TopicPartition(topic, p), OffsetSpec.latest())));
            var pendingEnds = requestOffsets(query);
            var partitions = new TreeMap<String, Integer>();
            var missing = new HashMap<TopicPartition, OffsetSpec>();
            for (String topic : cached.keySet()) {
                int count = get(descriptions.get(topic), "Describing topic " + topic, settingsForErrors, execution).partitions().size();
                partitions.put(topic, count);
                for (int p = 0; p < count; p++) if (!cached.get(topic).containsKey(p))
                    missing.put(new TopicPartition(topic, p), OffsetSpec.earliest());
            }
            var pendingStarts = requestOffsets(missing);
            var newEnds = new HashMap<TopicPartition, OffsetSpec>();
            missing.keySet().forEach(tp -> newEnds.put(tp, OffsetSpec.latest()));
            var pendingNewEnds = requestOffsets(newEnds);
            var ends = offsetValues(pendingEnds, "Reading the end offsets", execution);
            ends.putAll(offsetValues(pendingNewEnds, "Reading the end offsets", execution));
            return new LagOffsets(partitions, ends, offsetValues(pendingStarts, "Reading the log start offsets", execution));
        } catch (RuntimeException failure) {
            throw sql("Reading topic offsets", failure, settingsForErrors);
        }
    }

    private Map<TopicPartition, Long> offsetValues(KafkaFuture<Map<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo>> pending,
            String what, Execution execution) throws SQLException {
        var offsets = new HashMap<TopicPartition, Long>();
        get(pending, what, settingsForErrors, execution).forEach((tp, info) -> offsets.put(tp, info.offset()));
        return offsets;
    }

    /**
     * Per partition, the earliest offset whose timestamp is at or after {@code timestamp}; empty when no
     * record is that recent. A negative timestamp is never sent: ListOffsets reads -1, -2, -3 and so on as
     * requests for special offsets (latest, earliest, max timestamp). Every record is at or after a negative
     * timestamp, so the answer there is the log start, or empty for a partition with nothing to read.
     */
    public Map<Integer, OptionalLong> offsetsForTimes(String topic, int partitions, long timestamp)
            throws SQLException {
        return offsetsForTimes(topic, partitions, timestamp, null);
    }

    public Map<Integer, OptionalLong> offsetsForTimes(String topic, int partitions, long timestamp, Execution execution)
            throws SQLException {
        Map<Integer, OptionalLong> out = new TreeMap<>();
        if (timestamp < 0) {
            Map<Integer, Long> start = logStartOffsets(topic, partitions, execution);
            Map<Integer, Long> end = endOffsets(topic, partitions, execution).offsets();
            start.forEach((p, s) -> out.put(p, s.equals(end.get(p)) ? OptionalLong.empty() : OptionalLong.of(s)));
            return out;
        }
        list(topic, partitions, OffsetSpec.forTimestamp(timestamp), "Looking up offsets by time in " + topic, execution)
                .forEach((p, info) -> out.put(p, info.offset() < 0 ? OptionalLong.empty() : OptionalLong.of(info.offset())));
        return out;
    }

    private Map<Integer, ListOffsetsResult.ListOffsetsResultInfo> list(String topic, int partitions, OffsetSpec spec,
                                                                       String what, Execution execution) throws SQLException {
        Map<Integer, ListOffsetsResult.ListOffsetsResultInfo> out = new TreeMap<>();
        list(Map.of(topic, partitions), spec, what, execution)
                .forEach((tp, info) -> out.put(tp.partition(), info));
        return out;
    }

    private Map<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> list(Map<String, Integer> topics,
            OffsetSpec spec, String what, Execution execution) throws SQLException {
        if (topics.isEmpty()) return Map.of();
        var query = new HashMap<TopicPartition, OffsetSpec>();
        topics.forEach((topic, partitions) -> {
            for (int p = 0; p < partitions; p++) query.put(new TopicPartition(topic, p), spec);
        });
        return get(requestOffsets(query), what, settingsForErrors, execution);
    }

    private KafkaFuture<Map<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo>> requestOffsets(Map<TopicPartition, OffsetSpec> query) {
        return query.isEmpty() ? KafkaFuture.completedFuture(Map.of()) : admin.listOffsets(query, READ_COMMITTED).all();
    }

    // ------------------------------------------------------------------ errors

    private static <T> T get(Future<T> future, String what, Map<String, Object> settings) throws SQLException {
        return get(future, what, settings, null);
    }

    private static <T> T await(Future<T> future, Execution execution)
            throws SQLException, ExecutionException, InterruptedException {
        return execution == null ? future.get() : execution.awaitFuture(future);
    }

    private static <T> T get(Future<T> future, String what, Map<String, Object> settings, Execution execution) throws SQLException {
        try {
            return await(future, execution);
        } catch (ExecutionException e) {
            throw sql(what, e.getCause(), settings);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw sql(what, e, settings);
        }
    }

    /** The cause is attached as a redacted copy: its messages, causes and suppressed exceptions included. */
    private static SQLException sql(String what, Throwable cause, Map<String, Object> settings) {
        String detail = ConfigErrors.detail(cause);
        return new SQLException(sentence(what + " failed: " + Secrets.redact(detail, settings)), KAFKA_FAILURE,
                Secrets.sanitize(cause, settings));
    }

    /** For tests: how many pairs are opening or in use in this JVM. */
    static int openCount() {
        synchronized (OPEN) {
            return OPEN.size();
        }
    }
}
