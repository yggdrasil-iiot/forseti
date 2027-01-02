package yggdrasil.forseti.bridge;

import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

/** What a running bridge says on standard error, written on a thread of its own: when nobody reads the log, neither the records nor the
 *  reconnect wait for it. Lines past the limits are dropped, and {@code [BRIDGE] lines-dropped} says how many as soon as lines are written
 *  again. */
final class ErrorLog implements Consumer<String>, AutoCloseable {
    /** After how many lines it says what was dropped, when lines keep coming. */
    private static final int REPORT = 100;

    private final BlockingQueue<String> lines;
    private final AtomicLong waiting = new AtomicLong(), dropped = new AtomicLong();   // waiting: characters
    private final AtomicReference<String> failure = new AtomicReference<>();
    private final long chars;
    private final Consumer<String> out;
    private final Thread thread;
    private volatile boolean closed;

    /** @param most how many lines wait at most, and {@code chars} how many characters */
    ErrorLog(int most, long chars, Consumer<String> out) {
        lines = new LinkedBlockingQueue<>(most);
        this.chars = chars;
        this.out = out;
        thread = new Thread(this::run, "error-log");
        thread.setDaemon(true);
        thread.start();
    }

    /** Never waits. */
    @Override public void accept(String line) {
        if (waiting.addAndGet(line.length()) <= chars && lines.offer(line)) return;
        waiting.addAndGet(-line.length());
        dropped.incrementAndGet();
    }

    /** Why the run failed, once: never dropped, and the next line that is written. */
    void fail(String line) { failure.set(line); }

    private void run() {
        try {
            for (int since = 0; ; ) {
                boolean last = closed;   // read before the poll: what was added before the close is still written
                String line = lines.poll(100, TimeUnit.MILLISECONDS);
                why();
                if (line != null) {
                    waiting.addAndGet(-line.length());
                    write(line, 1);
                    since++;
                }
                if (line == null || last || since >= REPORT) {
                    why();
                    long n = dropped.getAndSet(0);
                    if (n > 0) write("[BRIDGE] lines-dropped {\"lines\":" + n + "}", n);
                    since = 0;
                }
                if (line == null && last) return;
            }
        } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
    }

    private void why() {
        String line = failure.getAndSet(null);
        if (line != null) write(line, 1);
    }

    /** @param stands for how many lines it stands, which are dropped with it */
    private void write(String line, long stands) {
        try { out.accept(line); } catch (RuntimeException e) { dropped.addAndGet(stands); }
    }

    /** Waits a second at most for the lines that are left. */
    @Override public void close() {
        closed = true;
        try { thread.join(1_000); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
    }
}
