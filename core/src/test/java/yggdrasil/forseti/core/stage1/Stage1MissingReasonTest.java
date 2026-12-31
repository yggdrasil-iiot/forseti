package yggdrasil.forseti.core.stage1;

import static org.junit.jupiter.api.Assertions.*;
import static yggdrasil.forseti.core.stage1.Driver.*;
import static yggdrasil.forseti.core.stage1.Fixtures.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.BooleanNode;
import com.fasterxml.jackson.databind.node.DoubleNode;
import com.fasterxml.jackson.databind.node.NullNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.List;
import org.junit.jupiter.api.Test;
import yggdrasil.forseti.core.Json;
import yggdrasil.forseti.core.canon.Canonical;
import yggdrasil.forseti.core.input.InputParser;
import yggdrasil.forseti.core.input.Inputs;
import yggdrasil.forseti.core.journal.Disposition;

/** Q-wire v1 W8 (docs/contracts/upstream/q-wire.md) leaves the verdict on an explicit missing reading to each consumer. Owner decision
 *  2026-12-17: Forseti keeps refusing a member whose {@code value} is null ({@code rejected schema-invalid}, {@code refs.check = value})
 *  and records the member's {@code missingReason} in the refusal's {@code refs}: the raw string as {@code missingReason} and whether it
 *  is one of the contract's reasons as {@code missingReasonKnown}. An unknown string is recorded too. oracle/tests/test_stage1.py
 *  builds the same message and pins the same {@link #MEMBER_BODIES_DIGEST}. */
class Stage1MissingReasonTest {
    static final String MSG = InputParser.MESSAGES;
    /** JCS SHA-256 of {@code {part: disposition body without inputKind}} over every member of {@link #message}; the oracle pins the
     *  same literal. */
    static final String MEMBER_BODIES_DIGEST = "173643eaa960b99778391c917ddc791816f42999568cfd15818e517c8f00d466";

    static ObjectNode missing(String metric, String reason) {
        ObjectNode m = member(metric, NullNode.getInstance(), 0, T);
        if (reason != null) m.put("missingReason", reason);
        return m;
    }

    /** Torque missing with a known reason, Unplugged with an unknown one, NoReason null without a reason, Running with a value. */
    static ObjectNode message(Driver d) {
        return d.message(NR1, T, missing("Torque", "value-absent"), missing("Unplugged", "sensor-unplugged"), missing("NoReason", null),
            member("Running", BooleanNode.TRUE, 0, T));
    }

    static ObjectNode refs(String reason, boolean known) {
        return Json.object().put("check", "value").put("missingReason", reason).put("missingReasonKnown", known);
    }

    @Test void theRefusalStaysAndCarriesTheMissingReason() {
        Driver d = Driver.station1();
        Inputs.InputRecord r = d.input(MSG, message(d));
        d.cut();
        for (String metric : List.of("Torque", "Unplugged", "NoReason")) {
            Disposition x = d.disposition(r, "member:" + metric);
            assertEquals(Disposition.Reason.SCHEMA_INVALID, x.body().reason(), metric);
            assertEquals(Disposition.Kind.REJECTED, x.body().disposition(), metric);
        }
        assertEquals(refs("value-absent", true), d.disposition(r, "member:Torque").body().refs());
        assertEquals(refs("sensor-unplugged", false), d.disposition(r, "member:Unplugged").body().refs());
        assertEquals(Json.object().put("check", "value"), d.disposition(r, "member:NoReason").body().refs());
        Disposition running = d.disposition(r, "member:Running");
        assertEquals(Disposition.Reason.ACCEPTED, running.body().reason());
        assertEquals(Json.object(), running.body().refs());
        ObjectNode bodies = Json.object();
        for (Disposition x : d.dispositions(r)) {   // the oracle names the input by its topic, so inputKind is left out of the pin
            ObjectNode b = x.body().toJson();
            b.remove("inputKind");
            bodies.set(x.key().part(), b);
        }
        assertEquals(List.of("member:NoReason", "member:Running", "member:Torque", "member:Unplugged"), sortedParts(bodies));
        assertEquals(MEMBER_BODIES_DIGEST, Canonical.digest(bodies));
    }

    @Test void everyContractReasonIsKnown() {
        for (String reason : Inputs.Q_WIRE_MISSING_REASONS) {
            Driver d = Driver.station1();
            Inputs.InputRecord r = d.input(MSG, d.message(NR1, T, missing("Torque", reason), member("Running", BooleanNode.TRUE, 0, T)));
            d.cut();
            assertEquals(refs(reason, true), d.disposition(r, "member:Torque").body().refs(), reason);
        }
        assertEquals(List.of("read-failed", "read-timeout", "status-absent", "value-absent", "type-mismatch", "member-absent", "duplicate-name"), Inputs.Q_WIRE_MISSING_REASONS);
    }

    @Test void aMemberWithAValueIsJudgedAsBeforeEvenWithAStrayReason() {
        // the bridge never writes missingReason next to a value; a reader that meets one leaves the member's judgement alone
        Driver plain = Driver.station1(), stray = Driver.station1();
        Inputs.InputRecord a = plain.input(MSG, plain.message(NR1, T, member("Torque", new DoubleNode(20.5), 0, T)));
        Inputs.InputRecord b = stray.input(MSG, stray.message(NR1, T, member("Torque", new DoubleNode(20.5), 0, T).put("missingReason", "read-failed")));
        plain.cut();
        stray.cut();
        JsonNode x = plain.disposition(a, "member:Torque").body().toJson(), y = stray.disposition(b, "member:Torque").body().toJson();
        assertEquals(Disposition.Reason.ACCEPTED.wire(), y.get("reason").asText());
        assertEquals(Json.object(), y.get("refs"));
        ((ObjectNode) x).remove("payloadDigest");   // the raw record differs by the stray field, and so does its digest
        ((ObjectNode) y).remove("payloadDigest");
        assertEquals(x, y);
    }

    @Test void aNonStringReasonOrAnotherRefusalIsNotRecorded() {
        Driver d = Driver.station1();
        ObjectNode number = member("Torque", NullNode.getInstance(), 0, T);
        number.put("missingReason", 7);
        ObjectNode object = member("Unplugged", Json.object(), 0, T);   // refused for its value, but the value is not null
        object.put("missingReason", "read-failed");
        Inputs.InputRecord r = d.input(MSG, d.message(NR1, T, number, object, member("Running", BooleanNode.TRUE, 0, T)));
        d.cut();
        assertEquals(Json.object().put("check", "value"), d.disposition(r, "member:Torque").body().refs());
        assertEquals(Json.object().put("check", "value"), d.disposition(r, "member:Unplugged").body().refs());
    }

    @Test void anAbsentValueCountsAsNull() {
        Driver d = Driver.station1();
        ObjectNode absent = missing("Torque", "read-timeout");
        absent.remove("value");
        Inputs.InputRecord r = d.input(MSG, d.message(NR1, T, absent, member("Running", BooleanNode.TRUE, 0, T)));
        d.cut();
        assertEquals(refs("read-timeout", true), d.disposition(r, "member:Torque").body().refs());
    }

    private static List<String> sortedParts(ObjectNode n) {
        List<String> l = new java.util.ArrayList<>();
        n.fieldNames().forEachRemaining(l::add);
        java.util.Collections.sort(l);
        return l;
    }
}
