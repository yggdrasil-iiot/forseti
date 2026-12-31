package yggdrasil.forseti.bridge;

import java.util.List;
import java.util.regex.Pattern;
import org.eclipse.tahu.message.model.PropertyDataType;
import org.eclipse.tahu.protobuf.SparkplugBProto.Payload;

/** The birth number of a message (Muninn's Q-wire session contract, docs/contracts/upstream/q-wire-session.md): the NBIRTH it belongs
 *  to, as two properties of the first metric. The bridge does not require it (SB18) and refuses no message because of it; it reads it
 *  only where {@code bdSeq} and {@code seq} cannot tell two births apart. */
record BirthNumber(String stream, long seq) {
    static final String STREAM = "birth_stream", SEQ = "birth_seq";
    private static final Pattern UUID = Pattern.compile("[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}");

    /** The number, or null when the message carries none or a faulty one (SB13). Read from the protobuf, because Tahu's model keeps only
     *  one value of a repeated key. */
    static BirthNumber of(Payload p) {
        BirthNumber n = null;
        for (int i = 0; i < p.getMetricsCount(); i++) {
            Payload.PropertySet s = p.getMetrics(i).getProperties();
            List<String> keys = s.getKeysList();
            boolean any = keys.contains(STREAM) || keys.contains(SEQ);
            if (i > 0) { if (any) return null; continue; }
            if (!any) return null;
            Payload.PropertyValue stream = single(s, STREAM), seq = single(s, SEQ);
            if (stream == null || seq == null || !stream.hasStringValue() || !seq.hasLongValue()) return null;
            if (stream.getType() != PropertyDataType.String.toIntValue() || seq.getType() != PropertyDataType.Int64.toIntValue()) return null;
            if (!UUID.matcher(stream.getStringValue()).matches() || seq.getLongValue() < 1 || seq.getLongValue() > Records.MAX_SAFE) return null;
            n = new BirthNumber(stream.getStringValue(), seq.getLongValue());
        }
        return n;
    }

    private static Payload.PropertyValue single(Payload.PropertySet s, String key) {
        int at = s.getKeysList().indexOf(key);
        if (at < 0 || at != s.getKeysList().lastIndexOf(key) || at >= s.getValuesCount() || s.getValues(at).getIsNull()) return null;
        return s.getValues(at);
    }

    /** Whether this birth came after {@code other}; two streams have no order (SB17). */
    boolean after(BirthNumber other) { return other != null && stream.equals(other.stream) && seq > other.seq; }
}
