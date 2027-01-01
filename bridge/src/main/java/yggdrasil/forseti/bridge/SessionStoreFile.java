package yggdrasil.forseti.bridge;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.channels.OverlappingFileLockException;
import java.nio.charset.StandardCharsets;
import java.nio.file.AccessDeniedException;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.Map;

/** The file of a {@link SessionStore}: {@code sessions.json} in its own directory, which one process at a time holds by a lock for its
 *  whole life. The first line is the SHA-256 of the rest. A write goes to a second file, is forced to the disk and then replaces the
 *  first, so a crash leaves the old content or the new one. */
final class SessionStoreFile implements AutoCloseable {
    static final int VERSION = 1;
    private static final ObjectMapper JSON = new ObjectMapper();

    /** The store cannot be used as it is: damaged, or of another input or output. */
    static final class Unusable extends IOException {
        private static final long serialVersionUID = 1L;
        Unusable(String why) { super(why); }
    }

    private final Path dir, file, next;
    private final FileChannel lockChannel;
    private final FileLock lock;
    private final ObjectNode identity = JSON.createObjectNode();

    /** @param identity what the store belongs to (broker, topics, client id); another one is refused */
    SessionStoreFile(Path dir, Map<String, String> identity) throws IOException {
        this.dir = Files.createDirectories(dir);
        file = dir.resolve("sessions.json");
        next = dir.resolve("sessions.json.next");
        this.identity.put("version", VERSION);
        new java.util.TreeMap<>(identity).forEach(this.identity::put);
        lockChannel = FileChannel.open(dir.resolve("lock"), StandardOpenOption.CREATE, StandardOpenOption.WRITE);
        FileLock l = null;
        try { l = lockChannel.tryLock(); } catch (OverlappingFileLockException e) { /* held in this process */ }
        if (l == null) { lockChannel.close(); throw new IOException("the session store " + dir + " is in use by another bridge"); }
        lock = l;
    }

    /** The state last written, or null when there is none yet. */
    JsonNode read() throws IOException {
        String text;
        try { text = Files.readString(file, StandardCharsets.ISO_8859_1); } catch (NoSuchFileException e) { return null; }
        int end = text.indexOf('\n');
        byte[] body = text.substring(end + 1).getBytes(StandardCharsets.ISO_8859_1);
        if (end < 0 || !BridgeCore.sha256(body).equals(text.substring(0, end))) throw new Unusable("the session store " + file + " is damaged");
        JsonNode n = JSON.readTree(body);
        if (!identity.equals(n.get("identity"))) throw new Unusable("the session store " + file + " belongs to " + n.get("identity") + ", not to " + identity);
        return n.get("state");
    }

    /** Keeps an unusable file under another name, so that the store is empty. */
    Path setAside() throws IOException {
        Path to = dir.resolve("sessions.json.discarded-" + System.currentTimeMillis());
        Files.move(file, to, StandardCopyOption.ATOMIC_MOVE);
        return to;
    }

    void write(ObjectNode state) throws IOException {
        ObjectNode n = JSON.createObjectNode();
        n.set("identity", identity);
        n.set("state", state);
        byte[] body = JSON.writeValueAsBytes(n);
        ByteBuffer b = ByteBuffer.wrap((BridgeCore.sha256(body) + "\n" + new String(body, StandardCharsets.ISO_8859_1)).getBytes(StandardCharsets.ISO_8859_1));
        try (FileChannel c = FileChannel.open(next, StandardOpenOption.CREATE, StandardOpenOption.WRITE, StandardOpenOption.TRUNCATE_EXISTING)) {
            while (b.hasRemaining()) c.write(b);
            c.force(true);
        }
        for (int i = 1; ; i++) try {
            Files.move(next, file, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
            break;
        } catch (AccessDeniedException e) {   // Windows: another program, such as a virus scanner, reads the file at this moment
            if (i == 10) throw e;
            try { Thread.sleep(20); } catch (InterruptedException x) { Thread.currentThread().interrupt(); throw e; }
        }
        // The rename itself reaches the disk with the directory; Windows cannot open one and needs no such step.
        if (!System.getProperty("os.name").startsWith("Windows")) try (FileChannel d = FileChannel.open(dir, StandardOpenOption.READ)) { d.force(true); }
    }

    @Override public void close() throws IOException {
        lock.release();
        lockChannel.close();
    }
}
