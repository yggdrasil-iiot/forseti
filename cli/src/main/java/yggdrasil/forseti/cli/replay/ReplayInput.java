package yggdrasil.forseti.cli.replay;

import com.fasterxml.jackson.databind.JsonNode;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.List;
import yggdrasil.forseti.cli.recording.Recording;

/** The conversion of one recording line into the business record an engine replay writes to the broker (plan D1): the recorded key
 *  (UTF-8, null when absent), every recorded header as a UTF-8 string, and the value bytes as recorded (never re-serialized,
 *  {@link Recording#valueBytes}). The recorded timestamp is not part of it: the broker stamps the record ({@code LogAppendTime}). A
 *  recorded line that carries the barrier header ({@link CutBarrierRecord#TYPE_HEADER}) or a header that is not a string is refused.
 *  The Kafka batch writer sends exactly this record, and the live replay reference ({@code LiveReference}) digests exactly this record,
 *  so the converted input the reference pre-registers is the input the engine receives. */
public record ReplayInput(byte[] key, List<Header> headers, byte[] value) {
    public record Header(String name, byte[] value) {}

    public static ReplayInput of(Recording.Line l) {
        List<Header> hs = new ArrayList<>();
        JsonNode h = l.record().headers();
        if (h != null) h.fields().forEachRemaining(e -> {
            if (e.getKey().equals(CutBarrierRecord.TYPE_HEADER)) throw new IllegalArgumentException("a recorded input carries the barrier header " + CutBarrierRecord.TYPE_HEADER);
            if (!e.getValue().isTextual()) throw new IllegalArgumentException("a recorded header is not a string: " + e.getKey());
            hs.add(new Header(e.getKey(), e.getValue().textValue().getBytes(StandardCharsets.UTF_8)));
        });
        byte[] key = l.record().key() == null ? null : l.record().key().getBytes(StandardCharsets.UTF_8);
        return new ReplayInput(key, List.copyOf(hs), Recording.valueBytes(l.bytes()));
    }

    /** Feeds this record into {@code md} in a framing that tells every field apart: the key's length ({@code -1} for none) and bytes,
     *  the header count, each header's name and value with their lengths, and the value with its length (lengths as 4-byte big-endian
     *  signed integers). */
    public void digestInto(MessageDigest md) {
        frame(md, key);
        md.update(ByteBuffer.allocate(4).putInt(headers.size()).array());
        for (Header x : headers) { frame(md, x.name().getBytes(StandardCharsets.UTF_8)); frame(md, x.value()); }
        frame(md, value);
    }

    private static void frame(MessageDigest md, byte[] b) {
        md.update(ByteBuffer.allocate(4).putInt(b == null ? -1 : b.length).array());
        if (b != null) md.update(b);
    }
}
