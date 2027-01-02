package yggdrasil.forseti.bridge;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.net.InetAddress;
import java.net.ServerSocket;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

class BrokerHangUpTest {
    @Test void aBrokerThatHangsUpLeavesNoThreadBehind() throws Exception {
        AtomicInteger taken = new AtomicInteger();
        String id = "hang-up-" + System.nanoTime();
        try (ServerSocket server = hangsUp(taken)) {
            MqttSource source = new MqttSource("tcp://127.0.0.1:" + server.getLocalPort(), id, new FrameQueue(10, 1_000), System::currentTimeMillis, true, () -> {}, System.err::println);
            for (int i = 0; i < 200 && taken.get() < 4; i++) Thread.sleep(100);   // two attempts, each asks for MQTT 3.1.1 and then 3.1
            source.close();
            assertTrue(taken.get() >= 4, "connections taken: " + taken);
            assertEquals(0, leftAfterAWhile(id));
        }
    }

    /** A broker's proxy while the broker restarts: it takes the connection and closes it. */
    private static ServerSocket hangsUp(AtomicInteger taken) throws Exception {
        ServerSocket server = new ServerSocket(0, 10, InetAddress.getLoopbackAddress());
        Thread t = new Thread(() -> {
            try {
                while (true) {
                    server.accept().close();
                    taken.incrementAndGet();
                }
            } catch (Exception closed) {
                // the test is over
            }
        });
        t.setDaemon(true);
        t.start();
        return server;
    }

    private static long connectThreads(String clientId) {
        return Thread.getAllStackTraces().keySet().stream()
                .filter(t -> t.getName().startsWith("MQTT Con: " + clientId)).count();
    }

    /** Paho's own connect threads end a moment after the connect fails; one that is stuck never does. */
    private static long leftAfterAWhile(String clientId) throws Exception {
        for (int i = 0; i < 50 && connectThreads(clientId) > 0; i++) {
            Thread.sleep(100);
        }
        return connectThreads(clientId);
    }
}
