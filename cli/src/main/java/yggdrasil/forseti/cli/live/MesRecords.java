package yggdrasil.forseti.cli.live;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.time.DateTimeException;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.*;
import java.util.function.UnaryOperator;
import yggdrasil.forseti.cli.recording.ScenarioBuilder;
import yggdrasil.forseti.core.Json;
import yggdrasil.forseti.core.canon.Canonical;

/** The files a manufacturing execution system hands over: {@code occupancy.jsonl} and {@code incidents.jsonl}, one CloudEvents 1.0 event
 *  per line. {@code dataschema} names the forseti schema of {@code data}. {@code time} is when it happened, and the extension
 *  {@code knownat} is when the system delivered the record; the schemas have no field for that. A file is in the order of
 *  {@code knownat}.
 *
 *  <p>Every record must pass {@link OccupancyRecords#checked} or {@link IncidentRecords#checked} under the approved binding. One that
 *  fails is refused with its line, because in a recording it would become a business disposition. */
public final class MesRecords {
    public static final String OCCUPANCY = "occupancy.jsonl", INCIDENTS = "incidents.jsonl";
    private static final DateTimeFormatter STAMP = DateTimeFormatter.ofPattern("uuuu-MM-dd'T'HH:mm:ss.SSS'Z'").withZone(ZoneOffset.UTC);

    private MesRecords() {}

    public static ScenarioBuilder.Records read(Path dir, Path registry, String stream) {
        Path payload = LiveEquipment.payload(registry, stream);
        LiveEquipment.OccupancyProfile op = LiveEquipment.occupancyProfile(payload);
        LiveEquipment.IncidentProfile ip = LiveEquipment.incidentProfile(payload);
        ObjectNode origin = Json.object();
        Set<String> ids = new HashSet<>();
        List<ScenarioBuilder.Delivered> occupancy = file(dir, OCCUPANCY, "urn:forseti:schema:occupancy:1.0.0", "eventTime", v -> OccupancyRecords.checked(v, op), ids, origin);
        List<ScenarioBuilder.Delivered> incidents = file(dir, INCIDENTS, "urn:forseti:schema:incident:1.0.0", "revisionEventTime", v -> IncidentRecords.checked(v, ip), ids, origin);
        return new ScenarioBuilder.Records(occupancy, incidents, origin);
    }

    private static List<ScenarioBuilder.Delivered> file(Path dir, String name, String schema, String timeField, UnaryOperator<ObjectNode> checked, Set<String> ids, ObjectNode origin) {
        byte[] raw;
        try { raw = Files.readAllBytes(dir.resolve(name)); } catch (IOException e) { throw new UncheckedIOException(e); }
        origin.put(name, Canonical.digestOf(raw));
        String text = new String(raw, StandardCharsets.UTF_8);
        if (!text.isEmpty() && !text.endsWith("\n")) throw new IllegalArgumentException(name + ": the last line is cut off");
        List<ScenarioBuilder.Delivered> l = new ArrayList<>();
        long before = Long.MIN_VALUE;
        int n = 0;
        for (String line : text.lines().toList()) {
            String at = name + ":" + ++n + ": ";
            try {
                JsonNode e = Json.read(line.getBytes(StandardCharsets.UTF_8));
                if (!"1.0".equals(Json.text(e, "specversion"))) throw new IllegalArgumentException("specversion");
                if (!schema.equals(Json.text(e, "dataschema"))) throw new IllegalArgumentException("dataschema is not " + schema);
                if (!ids.add(Json.text(e, "source") + "\n" + Json.text(e, "id"))) throw new IllegalArgumentException("the event id " + Json.text(e, "id") + " is used twice");
                if (!(e.get("data") instanceof ObjectNode data)) throw new IllegalArgumentException("data is an object");
                checked.apply(data);
                long time = stamp(e, "time"), known = stamp(e, "knownat");
                if (time != data.get(timeField).longValue()) throw new IllegalArgumentException("time differs from " + timeField);
                if (known < time) throw new IllegalArgumentException("knownat before time");
                if (known < before) throw new IllegalArgumentException("knownat goes back");
                before = known;
                l.add(new ScenarioBuilder.Delivered(data, known));
            } catch (IllegalArgumentException | UncheckedIOException x) { throw new IllegalArgumentException(at + x.getMessage(), x); }
        }
        return List.copyOf(l);
    }

    private static long stamp(JsonNode e, String field) {
        String s = Json.text(e, field);
        try {
            Instant i = Instant.parse(s);
            if (STAMP.format(i).equals(s)) return i.toEpochMilli();
        } catch (DateTimeException x) { /* refused below */ }
        throw new IllegalArgumentException(field + " is a UTC time with milliseconds");
    }
}
