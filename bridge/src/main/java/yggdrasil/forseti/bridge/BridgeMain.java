package yggdrasil.forseti.bridge;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

/**
 * The bridge process: MQTT in, Kafka out, until SIGTERM or until the {@code --stop-file} exists. On the stop signal it stops taking frames, writes what is already queued,
 * releases what a hold stage still holds, waits for every Kafka acknowledgement and writes the run record; any failure on the way
 * exits 1 with the failure in the run record.
 *
 * <pre>
 * forseti-bridge --mqtt tcp://host:1883 --kafka host:9092 [--client-id id] [--pins pins.json] [--routing routing.json]
 *   [--joining-devices joining.json]
 *   [--messages-topic ot.messages] [--sessions-topic ot.sessions] [--dead-letter-topic ot.dead-letter]
 *   [--hold-ms N [--hold-start-ms M]] [--source-offset-ms N] [--hold-death edge] [--raw-log frames.jsonl] [--run-record run.json]
 *   [--queue 10000] [--buffer-bytes 33554432] [--stop-file stop] [--reconnect true]
 *   [--session-store dir [--close-sessions true] [--discard-session-store true]]
 * </pre>
 * Without {@code --reconnect true} a lost MQTT connection fails the run. With it the bridge writes a {@code session-down} for every open
 * session, connects again until it succeeds (also at the start) and treats the data of each edge as birthless until its next NBIRTH; a
 * Kafka failure still fails the run. It never asks an edge for a rebirth. An edge whose own
 * connection stayed up is therefore born again only when Muninn runs with {@code --confirm} (its {@code store-confirmation.md}).
 * Once subscribed it prints {@code [BRIDGE] subscribed <filter> on <broker>}, and then {@code [BRIDGE] session <kind> <edge> <device>}
 * for every session event it writes; a runner starts the publishers only after that line, so
 * no birth precedes the subscription. While it refuses data of an edge because of its birth it says so on standard error ({@link EdgeNotices}).
 * {@code --stop-file} is the stop signal of a runner that cannot deliver SIGTERM to a JVM (on
 * Windows a terminated process runs no shutdown hook): the bridge checks for the file between frames and stops as on SIGTERM.
 * With {@code --session-store} the bridge keeps its open sessions in that directory. At its start it ends the sessions the run before left
 * open, with a {@code session-down} each, before it takes a frame; a stop writes nothing. {@code --close-sessions true} does only that
 * and exits. A damaged store, or one of another broker, client id or topic, stops the start with exit 2, unless
 * {@code --discard-session-store true} sets that file aside. One bridge at a time may use a store.
 * {@code pins.json} is a JSON object from device to the pinned {@code definitionSha256}. With {@code --routing} (the routing manifest,
 * which preflight always passes) every routed device must have a pin, or the bridge exits 2 naming the devices; without it the run
 * record lists the devices that came up unpinned. {@code joining.json} is a JSON array of the devices that send joining results (Q-wire
 * event v2); each must have a pin, or the bridge exits 2. List a device only when the engine keeps such records out of its samples. Without {@code --hold-ms} and
 * {@code --source-offset-ms} no D3 stage runs. {@code --hold-death <edge>} runs the one input stage, {@link DeathAfterBirthStage}
 * (injection 25(a)): the edge's first NDEATH after a birth is handed to the core only after the edge's next NBIRTH; without it the
 * core sees every frame in arrival order.
 */
public final class BridgeMain {
    private BridgeMain() {}

    public static void main(String[] args) throws Exception {
        Map<String, String> a = new TreeMap<>();
        for (int i = 0; i < args.length; i++) {
            if (!args[i].startsWith("--") || i + 1 >= args.length) usage("unexpected argument " + args[i]);
            a.put(args[i].substring(2), args[++i]);
        }
        for (String k : a.keySet())
            if (!List.of("mqtt", "kafka", "client-id", "pins", "routing", "joining-devices", "messages-topic", "sessions-topic", "dead-letter-topic", "hold-ms", "hold-start-ms",
                "source-offset-ms", "hold-death", "raw-log", "run-record", "queue", "buffer-bytes", "stop-file", "reconnect", "session-store", "close-sessions", "discard-session-store").contains(k)) usage("unknown option --" + k);
        if (!a.containsKey("mqtt") || !a.containsKey("kafka")) usage("--mqtt and --kafka are required");
        if (a.containsKey("hold-start-ms") && !a.containsKey("hold-ms")) usage("--hold-start-ms needs --hold-ms");
        for (String k : List.of("reconnect", "close-sessions", "discard-session-store"))
            if (a.containsKey(k) && !List.of("true", "false").contains(a.get(k))) usage("--" + k + " takes true or false");
        boolean closeOnly = Boolean.parseBoolean(a.get("close-sessions"));
        if (!a.containsKey("session-store") && (a.containsKey("close-sessions") || a.containsKey("discard-session-store"))) usage("--close-sessions and --discard-session-store need --session-store");
        if (a.containsKey("session-store")) for (String k : List.of("hold-ms", "source-offset-ms", "hold-death")) if (a.containsKey(k)) usage("--session-store does not go with --" + k);
        boolean reconnect = Boolean.parseBoolean(a.get("reconnect"));
        String clientId = a.getOrDefault("client-id", "forseti-bridge");
        Records.Topics topics = new Records.Topics(a.getOrDefault("messages-topic", Records.Topics.DEFAULT.messages()),
            a.getOrDefault("sessions-topic", Records.Topics.DEFAULT.sessions()), a.getOrDefault("dead-letter-topic", Records.Topics.DEFAULT.deadLetter()));
        List<Stage> stages = new ArrayList<>();
        if (a.containsKey("source-offset-ms")) stages.add(new SourceOffsetStage(Long.parseLong(a.get("source-offset-ms"))));
        if (a.containsKey("hold-ms")) stages.add(new HoldStage(Long.parseLong(a.getOrDefault("hold-start-ms", "0")), Long.parseLong(a.get("hold-ms"))));
        List<InputStage> inputs = new ArrayList<>();
        if (a.containsKey("hold-death")) inputs.add(new DeathAfterBirthStage(a.get("hold-death")));
        Path runRecord = a.containsKey("run-record") ? Path.of(a.get("run-record")) : null;
        Path stopFile = a.containsKey("stop-file") ? Path.of(a.get("stop-file")) : null;
        if (stopFile != null && Files.exists(stopFile)) usage("the stop file " + stopFile + " exists before the start");
        Map<String, String> pins = pins(a.get("pins"));
        if (a.containsKey("routing")) {
            List<String> missing = unpinned(routingDevices(Path.of(a.get("routing"))), pins);
            if (!missing.isEmpty()) usage("devices of the routing manifest without a pin: " + String.join(", ", missing));
        }
        Set<String> joining = joiningDevices(a.get("joining-devices"));
        List<String> unpinnedJoining = unpinned(List.copyOf(joining), pins);
        if (!unpinnedJoining.isEmpty()) usage("joining devices without a pin: " + String.join(", ", unpinnedJoining));
        BridgeCore core = new BridgeCore(pins, joining);

        SessionStoreFile storeFile = null;
        if (a.containsKey("session-store")) try {
            storeFile = new SessionStoreFile(Path.of(a.get("session-store")), Map.of("mqtt", a.get("mqtt"), "filter", MqttSource.FILTER, "kafka", a.get("kafka"),
                "clientId", clientId, "messages", topics.messages(), "sessions", topics.sessions(), "deadLetter", topics.deadLetter()));
            try { storeFile.read(); }
            catch (SessionStoreFile.Unusable e) {
                if (!Boolean.parseBoolean(a.get("discard-session-store"))) usage(e.getMessage());
                System.err.println("[BRIDGE] " + e.getMessage() + "; kept as " + storeFile.setAside() + ", no session of it is ended");
            }
        } catch (java.io.IOException e) { usage(e.getMessage()); }
        SessionStore store = storeFile == null ? null : new SessionStore(storeFile, topics);

        RunRecord run = new RunRecord();
        FrameQueue queue = new FrameQueue(Integer.parseInt(a.getOrDefault("queue", "10000")), 10_000);
        CountDownLatch done = new CountDownLatch(1);
        Thread main = Thread.currentThread();
        boolean[] stop = {false};
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            synchronized (stop) { stop[0] = true; }
            try { done.await(120, TimeUnit.SECONDS); } catch (InterruptedException e) { main.interrupt(); }
        }));
        int exit = 0;
        ErrorLog err = new ErrorLog(4_000, 8_000_000, System.err::println);
        try (KafkaSink sink = KafkaSink.connect(a.get("kafka"), clientId, Long.parseLong(a.getOrDefault("buffer-bytes", "33554432")));
             RawFrameLog log = a.containsKey("raw-log") ? new RawFrameLog(Path.of(a.get("raw-log"))) : null) {
            Pipeline pipeline = new Pipeline(core, inputs, stages, sink, topics, run, log, BridgeMain::printSession)
                .tell(new EdgeNotices(() -> System.nanoTime() / 1_000_000, err));
            if (store != null) {
                store.recover(sink, run, BridgeMain::printSession);
                pipeline.keep(store);
            }
            if (!closeOnly) try (MqttSource source = new MqttSource(a.get("mqtt"), clientId, queue, System::currentTimeMillis, reconnect, () -> {
                System.out.println("[BRIDGE] subscribed " + MqttSource.FILTER + " on " + a.get("mqtt"));
                System.out.flush();
            }, err)) {
                while (true) {
                    synchronized (stop) { if (stop[0]) break; }
                    if (stopRequested(stopFile)) break;
                    Frame f = queue.poll(100);
                    long now = System.currentTimeMillis();
                    if (f == null) pipeline.tick(now); else pipeline.accept(f, now);
                }
            }
            for (Frame f = queue.pollNow(); f != null; f = queue.pollNow()) pipeline.accept(f, System.currentTimeMillis());
            pipeline.drain(System.currentTimeMillis());
            run.end("stopped", null);
        } catch (Exception e) {
            run.end("failed", e.toString());
            err.fail("[BRIDGE] failed: " + e);
            exit = 1;
        } finally {
            run.pins(a.containsKey("routing"), core.unpinnedSeen());
            run.brokenTimestampOrigins(core.brokenTimestampOrigins());
            run.lateRebirths(core.lateRebirths());
            run.otherStreams(core.otherStreams());
            run.held(core.held());
            if (store != null) run.store(store.record());
            try (SessionStoreFile closed = storeFile) {   // also when the record cannot be written
                if (runRecord != null) run.write(runRecord, inputs, stages);
            } finally {
                err.close();
                done.countDown();
            }
        }
        if (exit != 0) Runtime.getRuntime().halt(exit);
    }

    /** {@code [BRIDGE] session <kind> <edge> <device>}: a runner waits for the session-up of every device before it drives. */
    static String sessionLine(Emitted.SessionEvent e) { return "[BRIDGE] session " + e.kind() + " " + EdgeNotices.name(e.edge()) + " " + EdgeNotices.name(e.device()); }

    private static void printSession(Emitted.SessionEvent e) {
        System.out.println(sessionLine(e));
        System.out.flush();
    }

    /** True once the stop file exists ({@code --stop-file}); never without one. */
    static boolean stopRequested(Path stopFile) { return stopFile != null && Files.exists(stopFile); }

    /** The device paths of a routing manifest ({@code devices {path -> {station, rawPartition}}}, the file preflight checks). */
    static List<String> routingDevices(Path file) throws java.io.IOException {
        JsonNode n = new ObjectMapper().readTree(Files.readAllBytes(file)).path("devices");
        if (!n.isObject() || n.isEmpty()) throw new IllegalArgumentException("routing: no devices object in " + file);
        List<String> l = new ArrayList<>();
        n.fieldNames().forEachRemaining(l::add);
        return l;
    }

    /** The routed devices without a pin, sorted; with a routing manifest each must be pinned, or the bridge refuses to start. */
    static List<String> unpinned(List<String> routed, Map<String, String> pins) {
        List<String> l = new ArrayList<>();
        for (String d : new java.util.TreeSet<>(routed)) if (!pins.containsKey(d)) l.add(d);
        return l;
    }

    /** The generation pin per device; a device without one is not compared. */
    static Map<String, String> pins(String file) throws java.io.IOException {
        if (file == null) return Map.of();
        JsonNode n = new ObjectMapper().readTree(Files.readAllBytes(Path.of(file)));
        if (!n.isObject()) throw new IllegalArgumentException("pins: a JSON object from device to definitionSha256 expected");
        Map<String, String> m = new TreeMap<>();
        for (Iterator<Map.Entry<String, JsonNode>> it = n.fields(); it.hasNext(); ) {
            Map.Entry<String, JsonNode> x = it.next();
            if (!x.getValue().isTextual() || !x.getValue().textValue().matches("[0-9a-f]{64}")) throw new IllegalArgumentException("pins: " + x.getKey() + " is not a SHA-256");
            m.put(x.getKey(), x.getValue().textValue());
        }
        return m;
    }

    /** The devices registered for joining results; none without the option. */
    static Set<String> joiningDevices(String file) throws java.io.IOException {
        if (file == null) return Set.of();
        JsonNode n = new ObjectMapper().readTree(Files.readAllBytes(Path.of(file)));
        if (!n.isArray() || n.isEmpty()) throw new IllegalArgumentException("joining devices: a JSON array of device paths expected");
        Set<String> s = new TreeSet<>();
        for (JsonNode d : n) {
            if (!d.isTextual() || d.textValue().isEmpty()) throw new IllegalArgumentException("joining devices: not a device path: " + d);
            s.add(d.textValue());
        }
        return s;
    }

    private static void usage(String why) {
        System.err.println("forseti-bridge: " + why);
        System.exit(2);
    }
}
