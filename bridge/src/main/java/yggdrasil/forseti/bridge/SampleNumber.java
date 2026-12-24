package yggdrasil.forseti.bridge;

import java.util.Objects;
import java.util.regex.Pattern;
import org.eclipse.tahu.message.model.PropertyDataType;
import org.eclipse.tahu.message.model.PropertySet;
import org.eclipse.tahu.message.model.PropertyValue;

/** The Q-wire v2 sample number of one DDATA (Muninn's {@code q-wire-v2.md}, draft): the record's stream and number, and whether the
 *  message is a replay of an earlier sample. {@link #of} applies W22: a message in which any metric carries a v2 field must carry them
 *  whole and alike on every metric, or none of its values is used. */
record SampleNumber(String stream, long seq, boolean historical) {
    private static final Pattern UUID = Pattern.compile("[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}");

    /** A v2 message that breaks W22. */
    static final class Broken extends Exception {
        Broken(String m) { super(m); }
    }

    /** The number of a DDATA, or null for a v1 message (no metric carries a v2 field).
     *  @param definitionSha256 the hash of the current session's {@code governed_definition}, which a replay must name */
    static SampleNumber of(SparkplugPayloads.Decoded p, String definitionSha256) throws Broken {
        boolean v2 = false;
        for (SparkplugPayloads.DecodedMetric m : p.metrics())
            v2 |= m.historical() || has(m.properties(), SparkplugPayloads.SAMPLE_STREAM) || has(m.properties(), SparkplugPayloads.SAMPLE_SEQ)
                || has(m.properties(), SparkplugPayloads.DEFINITION_SHA256) || has(m.properties(), SparkplugPayloads.SAMPLED_AT);
        if (!v2) return null;
        SampleNumber first = null;
        for (SparkplugPayloads.DecodedMetric m : p.metrics()) {
            String stream = SparkplugPayloads.text(m.properties(), SparkplugPayloads.SAMPLE_STREAM);
            if (stream == null || !UUID.matcher(stream).matches()) throw new Broken(m.name() + ": no usable sample_stream");
            Long seq = typed(m.properties(), SparkplugPayloads.SAMPLE_SEQ, PropertyDataType.Int64);
            if (seq == null) throw new Broken(m.name() + ": no usable sample_seq");
            if (m.historical() && !Objects.equals(definitionSha256, SparkplugPayloads.text(m.properties(), SparkplugPayloads.DEFINITION_SHA256)))
                throw new Broken(m.name() + ": definition_sha256 is not the session's definition");
            SampleNumber n = new SampleNumber(stream, seq, m.historical());
            if (first == null) first = n;
            else if (!first.equals(n)) throw new Broken(m.name() + ": another sample number than " + p.metrics().get(0).name());
        }
        return first;
    }

    private static boolean has(PropertySet p, String name) { return p != null && p.getPropertyValue(name) != null; }

    private static Long typed(PropertySet p, String name, PropertyDataType type) {
        PropertyValue<?> v = p == null ? null : p.getPropertyValue(name);
        return v == null || !type.equals(v.getType()) ? null : SparkplugPayloads.property(p, name);
    }
}
