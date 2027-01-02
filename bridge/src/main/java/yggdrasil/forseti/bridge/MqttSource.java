package yggdrasil.forseti.bridge;

import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.function.LongSupplier;
import org.eclipse.paho.client.mqttv3.IMqttDeliveryToken;
import org.eclipse.paho.client.mqttv3.MqttCallback;
import org.eclipse.paho.client.mqttv3.MqttClient;
import org.eclipse.paho.client.mqttv3.MqttConnectOptions;
import org.eclipse.paho.client.mqttv3.MqttException;
import org.eclipse.paho.client.mqttv3.MqttMessage;
import org.eclipse.paho.client.mqttv3.persist.MemoryPersistence;

/** The MQTT side (Paho v3): a clean-session subscriber to the whole Sparkplug namespace at QoS 1, so NDEATH and the Will (published at
 *  QoS 1) arrive at least once and data arrives as published (QoS 0). Each message becomes a {@link Frame} stamped with the bridge's
 *  receipt time and is handed to the {@link FrameQueue}; nothing is decoded on the callback thread. It publishes nothing.
 *
 *  <p>Paho's automatic reconnect stays off: frames lost while disconnected would leave no trace. Without {@code reconnect} a lost
 *  connection fails the run. With it the loss is queued as {@link Frame#connectionLost}, behind every frame received before it and
 *  ahead of every frame of the next connection, and one thread connects and subscribes again after 1 s, doubling to 30 s. */
public final class MqttSource implements AutoCloseable {
    public static final String FILTER = SparkplugTopic.NAMESPACE + "/#";
    static final long FIRST_WAIT_MS = 1_000, MAX_WAIT_MS = 30_000;

    private final MqttClient client;
    private final Runnable subscribed;
    private final Consumer<String> log;
    private final ScheduledThreadPoolExecutor connector;   // null without reconnect
    private long wait = FIRST_WAIT_MS;                  // connector thread only

    /** @param subscribed run after every successful subscription
     *  @param log takes the line of a lost connection or a failed attempt and must not wait: the reconnect comes after it */
    public MqttSource(String broker, String clientId, FrameQueue queue, LongSupplier clock, boolean reconnect, Runnable subscribed, Consumer<String> log) throws MqttException {
        this.subscribed = subscribed;
        this.log = log;
        this.connector = !reconnect ? null : new ScheduledThreadPoolExecutor(1, r -> {
            Thread t = new Thread(r, "mqtt-reconnect");
            t.setDaemon(true);
            return t;
        });
        if (connector != null) connector.setExecuteExistingDelayedTasksAfterShutdownPolicy(false);
        client = new MqttClient(broker, clientId, new MemoryPersistence());
        client.setCallback(new MqttCallback() {
            @Override public void connectionLost(Throwable cause) {
                if (connector == null) { queue.fail(new BridgeFailure("MQTT connection lost", cause)); return; }
                log.accept("[BRIDGE] MQTT connection lost: " + cause);
                queue.offer(Frame.connectionLost(clock.getAsLong()));
                retry();
            }
            @Override public void messageArrived(String topic, MqttMessage m) { queue.offer(new Frame(topic, m.getPayload(), clock.getAsLong())); }
            @Override public void deliveryComplete(IMqttDeliveryToken token) {}
        });
        if (connector == null) connect();
        else connector.execute(this::attempt);
    }

    private void connect() throws MqttException {
        MqttConnectOptions o = new MqttConnectOptions();
        o.setCleanSession(true);
        o.setAutomaticReconnect(false);
        LateHangUpSockets.use(o, client.getServerURI());
        client.connect(o);
        client.subscribe(FILTER, 1);
        subscribed.run();
    }

    private void attempt() {
        try {
            if (client.isConnected()) return;
            connect();
            wait = FIRST_WAIT_MS;
        } catch (MqttException e) {
            log.accept("[BRIDGE] MQTT connect failed: " + e);
            // Connected but not subscribed is no use, and Paho reports no loss for a disconnect the client asks for.
            try { if (client.isConnected()) client.disconnectForcibly(0, 1_000); } catch (MqttException ignored) { /* the next attempt tells */ }
            retry();
        }
    }

    private void retry() {
        try {
            connector.execute(() -> {
                long w = wait;
                wait = Math.min(MAX_WAIT_MS, w * 2);
                connector.schedule(this::attempt, w + ThreadLocalRandom.current().nextLong(w / 4 + 1), TimeUnit.MILLISECONDS);
            });
        } catch (java.util.concurrent.RejectedExecutionException closed) { /* the run is over */ }
    }

    @Override public void close() throws MqttException {
        if (connector != null) {
            // A scheduled retry is dropped; an attempt under way ends by itself, because Paho refuses to close a client that is connecting.
            connector.shutdown();
            try { connector.awaitTermination(35, TimeUnit.SECONDS); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
        }
        if (client.isConnected()) client.disconnect();
        client.close();
    }
}
