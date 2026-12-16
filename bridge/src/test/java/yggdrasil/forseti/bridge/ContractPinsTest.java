package yggdrasil.forseti.bridge;

import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.HexFormat;
import org.junit.jupiter.api.Test;

/** Byte copies of contracts owned by other repositories (docs/contracts/upstream/pins.json). The bridge reads Muninn's Q-wire contract;
 *  forseti keeps a copy, and this test checks that every copy still hashes to its pin. CI's contract-pins job also fetches the
 *  producer's file at the pinned commit and compares it with the pin. */
class ContractPinsTest {
    static final Path ROOT = Path.of("..").toAbsolutePath().normalize();

    @Test
    void everyCopyHashesToItsPin() throws Exception {
        JsonNode pins = new ObjectMapper().readTree(ROOT.resolve("docs/contracts/upstream/pins.json").toFile());
        JsonNode contracts = pins.get("contracts");
        assertTrue(contracts != null && contracts.isArray() && contracts.size() > 0, "pins.json lists no contract");
        boolean qWire = false;
        for (JsonNode c : contracts) {
            String name = c.get("name").textValue();
            qWire |= name.equals("q-wire");
            assertTrue(c.get("commit").textValue().matches("[0-9a-f]{40}"), "commit of " + name + " is not a full SHA");
            assertTrue(c.get("sha256").textValue().matches("[0-9a-f]{64}"), "sha256 of " + name + " is not a SHA-256");
            Path copy = ROOT.resolve(c.get("copy").textValue());
            assertTrue(Files.isRegularFile(copy), "missing copy " + copy);
            String got = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(Files.readAllBytes(copy)));
            assertEquals(c.get("sha256").textValue(), got, "copy of " + name + " differs from its pin");
        }
        assertTrue(qWire, "the Q-wire contract the bridge implements is pinned");
    }
}
