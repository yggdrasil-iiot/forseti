package yggdrasil.forseti.bridge;

import static org.junit.jupiter.api.Assertions.*;

import java.net.InetAddress;
import java.net.ServerSocket;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.Test;

/** A log that nobody reads, or reads too slowly, holds nothing up, and what was dropped is said. */
class ErrorLogTest {
    /** A reader that takes as many lines as it is let. */
    private static final class Reader {
        final List<String> read = Collections.synchronizedList(new ArrayList<>());
        final Semaphore let = new Semaphore(0);
        final CountDownLatch waiting = new CountDownLatch(1);
        void take(String s) {
            waiting.countDown();
            let.acquireUninterruptibly();
            read.add(s);
        }
    }
    private static void until(BooleanSupplier b) throws Exception {
        for (long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(60); !b.getAsBoolean(); Thread.sleep(5)) assertTrue(System.nanoTime() < end, "60 s");
    }

    @Test
    void whatDoesNotFitIsDroppedAndCounted() throws Exception {
        for (boolean byLength : new boolean[]{false, true}) {
            Reader r = new Reader();
            ErrorLog log = byLength ? new ErrorLog(1_000, 2, r::take) : new ErrorLog(2, 1_000, r::take);
            log.accept("1");
            r.waiting.await();
            for (int i = 2; i <= 6; i++) log.accept("" + i);
            r.let.release(1_000);
            until(() -> r.read.size() == 4);
            assertEquals(List.of("1", "2", "3", "[BRIDGE] lines-dropped {\"lines\":3}"), r.read);
            log.accept("7");
            until(() -> r.read.size() == 5);
            assertEquals("7", r.read.get(4), "there is room again");
            log.close();
        }
    }

    /** The log is full when the run fails: the reason is not one of the dropped lines, nor behind those that wait. */
    @Test
    void whyTheRunFailedIsWrittenFirst() throws Exception {
        Reader r = new Reader();
        ErrorLog log = new ErrorLog(2, 1_000, r::take);
        log.accept("1");
        r.waiting.await();
        for (int i = 2; i <= 6; i++) log.accept("" + i);
        log.fail("failed");
        r.let.release(1_000);
        until(() -> r.read.size() == 5);
        assertEquals(List.of("1", "failed", "2", "3", "[BRIDGE] lines-dropped {\"lines\":3}"), r.read);
        log.close();
    }

    /** The run fails while the hundredth line is written, after which the dropped lines would be said. */
    @Test
    void whyTheRunFailedIsWrittenBeforeWhatWasDropped() throws Exception {
        for (boolean fails : new boolean[]{true, false}) {
            Reader r = new Reader();
            ErrorLog log = new ErrorLog(150, 1_000, r::take);
            for (int i = 0; i < 200; i++) log.accept("x");
            r.let.release(99);
            until(() -> r.read.size() == 99 && r.let.hasQueuedThreads());
            if (fails) log.fail("failed");
            r.let.release(2);
            until(() -> r.read.size() == 101);
            assertEquals(Collections.nCopies(100, "x"), r.read.subList(0, 100));
            if (fails) assertEquals("failed", r.read.get(100)); else assertTrue(r.read.get(100).contains("lines-dropped"), r.read.get(100));
            r.let.release(1_000);
            log.close();
        }
    }

    /** More lines than the reader takes, for ever: the queue never runs empty. */
    @Test
    void droppedLinesAreSaidAlsoWhileLinesKeepComing() throws Exception {
        Reader r = new Reader();
        ErrorLog log = new ErrorLog(10, 1_000_000, r::take);
        for (int i = 0; i < 20; i++) log.accept("x");
        r.waiting.await();
        for (int i = 0; i < 250; i++) {
            int n = r.read.size();
            log.accept("x");
            log.accept("x");
            r.let.release();
            until(() -> r.read.size() > n);
        }
        assertTrue(r.read.stream().filter(s -> s.contains("lines-dropped")).count() >= 2);
        r.let.release(1_000);
        log.close();
    }

    @Test
    void aReaderThatNeverTakesALineDoesNotStopTheClose() {
        Reader r = new Reader();
        ErrorLog log = new ErrorLog(2, 1_000, r::take);
        for (int i = 0; i < 9; i++) log.accept("x");
        assertTimeoutPreemptively(Duration.ofSeconds(20), log::close);
        assertEquals(List.of(), r.read);
    }

    @Test
    void aWriteThatFailsIsOneDroppedLineAndTheNextIsWritten() throws Exception {
        List<String> read = Collections.synchronizedList(new ArrayList<>());
        AtomicInteger n = new AtomicInteger();
        ErrorLog log = new ErrorLog(10, 1_000, s -> { if (n.getAndIncrement() == 0) throw new IllegalStateException(); read.add(s); });
        log.accept("1");
        log.accept("2");
        until(() -> read.size() == 2);
        assertEquals(List.of("2", "[BRIDGE] lines-dropped {\"lines\":1}"), read);
        log.close();
    }

    /** The bridge connects again and the loss reaches the queue, though nobody reads standard error. */
    @Test
    void aLogThatNobodyReadsDoesNotStopTheReconnect() throws Exception {
        Reader r = new Reader();
        ErrorLog log = new ErrorLog(1, 1_000, r::take);
        AtomicInteger taken = new AtomicInteger();
        FrameQueue queue = new FrameQueue(10, 1_000);
        try (ServerSocket server = new ServerSocket(0, 10, InetAddress.getLoopbackAddress())) {
            Thread t = new Thread(() -> {
                try {
                    while (true) try (java.net.Socket s = server.accept()) {
                        taken.incrementAndGet();
                        s.getInputStream().read(new byte[1_000]);
                        s.getOutputStream().write(new byte[]{0x20, 2, 0, 0});      // CONNACK
                        byte[] sub = new byte[1_000];
                        s.getInputStream().read(sub);
                        s.getOutputStream().write(new byte[]{(byte) 0x90, 3, sub[2], sub[3], 1});   // SUBACK, then it hangs up
                        Thread.sleep(200);
                    }
                } catch (Exception closed) { /* the test is over */ }
            });
            t.setDaemon(true);
            t.start();
            MqttSource source = new MqttSource("tcp://127.0.0.1:" + server.getLocalPort(), "log-" + System.nanoTime(), queue, System::currentTimeMillis, true, () -> { }, log);
            until(() -> taken.get() >= 4);
            for (int i = 0; i < 3; i++) assertTrue(queue.poll(10_000).isConnectionLost());
            assertEquals(List.of(), r.read, "the first line still waits for its reader");
            r.let.release(1_000);
            source.close();
        }
        log.close();
    }
}
