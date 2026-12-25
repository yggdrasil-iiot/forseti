package yggdrasil.forseti.bridge;

import java.util.HashSet;
import java.util.List;
import java.util.Set;

/** What a record of Muninn's Q-wire event v2 (docs/contracts/upstream/q-wire-event-v2.md, a draft) adds to a process message: the
 *  Sparkplug group and the {@code record_kind}. {@link #of} refuses what one message shows by itself (E30, E31). Whether a record is
 *  complete and its metrics have the right types is the engine's check, against the definition and the intake table. */
record JoiningRecord(String group, String recordKind) {
    static final String RECORD_KIND = "record_kind", RESULT = "joining-result", INTAKE = "intake-coverage", DECLARATION = "declaration";
    private static final String INTAKE_PREFIX = "Intake/", ENTRY = "Intake/Entry";
    private static final List<String> ENTRIES = List.of("opened", "idle", "lost", "rejected");

    /** Whether any metric carries {@code record_kind}. */
    static boolean marks(SparkplugPayloads.Decoded p) {
        for (SparkplugPayloads.DecodedMetric m : p.metrics())
            if (m.properties() != null && m.properties().getPropertyValue(RECORD_KIND) != null) return true;
        return false;
    }

    /** @param sample the number {@link SampleNumber#of} read from the same message; null when it carries none */
    static JoiningRecord of(String group, SparkplugPayloads.Decoded p, SampleNumber sample) throws SampleNumber.Broken {
        if (sample == null) throw new SampleNumber.Broken("no sample number");
        SparkplugPayloads.DecodedMetric first = p.metrics().get(0);
        String kind = SparkplugPayloads.text(first.properties(), RECORD_KIND);
        if (kind == null || kind.equals(DECLARATION)) throw new SampleNumber.Broken(first.name() + ": no usable record_kind");
        Long time = first.timestamp();
        if (time == null || time < 0 || time > Records.MAX_SAFE) throw new SampleNumber.Broken(first.name() + ": no usable timestamp");
        Set<String> names = new HashSet<>();
        boolean intake = false, member = false;
        for (SparkplugPayloads.DecodedMetric m : p.metrics()) {
            if (!kind.equals(SparkplugPayloads.text(m.properties(), RECORD_KIND))) throw new SampleNumber.Broken(m.name() + ": another record_kind");
            if (!time.equals(m.timestamp())) throw new SampleNumber.Broken(m.name() + ": another timestamp");
            if (!names.add(m.name())) throw new SampleNumber.Broken(m.name() + ": twice");
            if (m.name().startsWith(INTAKE_PREFIX)) intake = true; else member = true;
        }
        // What may be mixed is known only for a kind and an entry this contract has (E31).
        if ((kind.equals(RESULT) && intake) || (kind.equals(INTAKE) && member && !unknownEntry(p)))
            throw new SampleNumber.Broken("members and intake metrics in one record");
        return new JoiningRecord(group, kind);
    }

    private static boolean unknownEntry(SparkplugPayloads.Decoded p) {
        SparkplugPayloads.DecodedMetric e = p.metric(ENTRY);
        return e != null && e.value() instanceof String s && !ENTRIES.contains(s);
    }
}
