package yggdrasil.forseti.bridge;

import java.util.ArrayList;
import java.util.List;
import java.util.function.Consumer;

/** The raw-frame log, the declared input stages, the core, then the declared D3 stages in order, then the writer. One thread drives
 *  it, so the frames of an edge keep their arrival order end to end unless a declared input stage permutes them (injection 25(a)); the
 *  raw-frame log always keeps the wire order. The D3 stages see only the core's output and never feed back into the session tracker. */
public final class Pipeline {
    private final BridgeCore core;
    private final List<InputStage> inputs;
    private final List<Stage> stages;
    private final Sink sink;
    private final Records.Topics topics;
    private final RunRecord run;
    private final RawFrameLog log;
    private final Consumer<Emitted.SessionEvent> sessions;
    private SessionStore store;
    private EdgeNotices notices;

    /** @param log the raw-frame log, or null when the run keeps none */
    public Pipeline(BridgeCore core, List<Stage> stages, Sink sink, Records.Topics topics, RunRecord run, RawFrameLog log) {
        this(core, stages, sink, topics, run, log, null);
    }

    /** @param sessions told of every session event once it is handed to the writer (the process prints it), or null */
    public Pipeline(BridgeCore core, List<Stage> stages, Sink sink, Records.Topics topics, RunRecord run, RawFrameLog log, Consumer<Emitted.SessionEvent> sessions) {
        this(core, List.of(), stages, sink, topics, run, log, sessions);
    }

    /** @param inputs the declared input stages, in order, between the raw-frame log and the core */
    public Pipeline(BridgeCore core, List<InputStage> inputs, List<Stage> stages, Sink sink, Records.Topics topics, RunRecord run, RawFrameLog log,
                    Consumer<Emitted.SessionEvent> sessions) {
        this.sessions = sessions;
        this.core = core;
        this.inputs = List.copyOf(inputs);
        this.stages = List.copyOf(stages);
        this.sink = sink;
        this.topics = topics;
        this.run = run;
        this.log = log;
    }

    /** Keeps the open sessions in {@code store}. The stages are injections of a test and hold records back, which the store does not know. */
    Pipeline keep(SessionStore store) {
        if (!inputs.isEmpty() || !stages.isEmpty()) throw new IllegalStateException("a session store with a stage");
        this.store = store;
        return this;
    }

    /** Tells {@code notices} what the core made of each frame. */
    Pipeline tell(EdgeNotices notices) { this.notices = notices; return this; }

    /** A notice is never a reason to lose a record: after a failure the run goes on without them. */
    private void notice(Consumer<EdgeNotices> c) {
        if (notices == null) return;
        try { c.accept(notices); }
        catch (RuntimeException e) {
            EdgeNotices failed = notices;
            notices = null;
            failed.failed(e);
        }
    }

    public List<InputStage> inputs() { return inputs; }
    public List<Stage> stages() { return stages; }
    public RunRecord run() { return run; }
    public BridgeCore core() { return core; }

    public void accept(Frame f, long now) {
        if (f.isConnectionLost()) {
            run.connectionLost();
            if (log != null) log.append(f);
            List<Emitted> l = core.connectionLost();
            notice(n -> n.connectionLost(core));
            if (store != null) store.before(core.edges(), l, core);
            through(0, l, now);
            notice(EdgeNotices::tick);
            return;
        }
        run.frame();
        if (log != null) log.append(f);
        notice(EdgeNotices::received);
        frames(0, List.of(f), now);
        notice(EdgeNotices::tick);
    }

    /** The frames through the input stages from {@code from} on, then each through the core and the D3 stages. */
    private void frames(int from, List<Frame> frames, long now) {
        List<Frame> cur = frames;
        for (int i = from; i < inputs.size(); i++) {
            List<Frame> next = new ArrayList<>();
            for (Frame x : cur) next.addAll(inputs.get(i).apply(x));
            cur = next;
        }
        for (Frame x : cur) {
            List<Emitted> l = core.accept(x);
            notice(n -> n.after(x, l, core));
            SparkplugTopic t = store == null ? null : SparkplugTopic.parse(x.topic());
            if (t != null) store.before(java.util.Set.of(t.edgeKey()), l, core);
            through(0, l, now);
        }
        if (store != null) store.tick(now, core);
    }

    /** Lets time pass: a hold window that has ended releases its records. */
    public void tick(long now) {
        for (int i = 0; i < stages.size(); i++) through(i + 1, stages.get(i).tick(now), now);
        if (store != null) store.tick(now, core);
        notice(EdgeNotices::tick);
    }

    /** End of the run: every held frame and record is released and written, then every write is acknowledged. */
    public void drain(long now) {
        for (int i = 0; i < inputs.size(); i++) frames(i + 1, inputs.get(i).drain(), now);
        for (int i = 0; i < stages.size(); i++) through(i + 1, stages.get(i).drain(now), now);
        sink.flush();
        if (store != null) store.stop(core);
        notice(EdgeNotices::finish);
    }

    private void through(int from, List<Emitted> records, long now) {
        List<Emitted> cur = records;
        for (int i = from; i < stages.size(); i++) {
            List<Emitted> next = new ArrayList<>();
            for (Emitted e : cur) next.addAll(stages.get(i).apply(e, now));
            cur = next;
        }
        for (Emitted e : cur) {
            Records.Out r = Records.encode(e, topics);
            if (store == null) sink.send(r); else sink.send(r, store.sending(e));
            run.written(r);
            if (sessions != null && e instanceof Emitted.SessionEvent se) sessions.accept(se);
        }
    }
}
