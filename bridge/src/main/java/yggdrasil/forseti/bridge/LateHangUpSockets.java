package yggdrasil.forseti.bridge;

import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetAddress;
import java.net.Socket;

import javax.net.SocketFactory;

import org.eclipse.paho.client.mqttv3.MqttConnectOptions;

/**
 * Sockets that report an end which comes before the first byte one second late.
 *
 * <p>Paho 1.2.5 starts its receiver thread and then waits, with no way out, until it sees that thread running. A
 * broker that accepts a connection and closes it at once, as a proxy in front of a restarting broker does, ends the
 * receiver before Paho looks. The waiting thread then stays for the life of the process, one for every CONNECT. The
 * second gives Paho time to look.
 */
final class LateHangUpSockets extends SocketFactory {

    private static final long LATE_MS = 1_000;

    /** Only for a plain {@code tcp://} broker; every other scheme brings its own sockets. */
    static void use(MqttConnectOptions options, String broker) {
        if (broker.startsWith("tcp://")) {
            options.setSocketFactory(new LateHangUpSockets());
        }
    }

    @Override
    public Socket createSocket() {
        return new Socket() {
            private InputStream in;

            @Override
            public synchronized InputStream getInputStream() throws IOException {
                if (in == null) {
                    in = new LateHangUp(super.getInputStream());
                }
                return in;
            }
        };
    }

    // Paho creates the socket first and connects it itself; it calls none of these.
    @Override
    public Socket createSocket(String host, int port) {
        throw new UnsupportedOperationException();
    }

    @Override
    public Socket createSocket(String host, int port, InetAddress local, int localPort) {
        throw new UnsupportedOperationException();
    }

    @Override
    public Socket createSocket(InetAddress host, int port) {
        throw new UnsupportedOperationException();
    }

    @Override
    public Socket createSocket(InetAddress host, int port, InetAddress local, int localPort) {
        throw new UnsupportedOperationException();
    }

    private static final class LateHangUp extends FilterInputStream {
        private boolean heard;

        LateHangUp(InputStream in) {
            super(in);
        }

        @Override
        public int read() throws IOException {
            byte[] one = new byte[1];
            return read(one, 0, 1) < 0 ? -1 : one[0] & 0xff;
        }

        @Override
        public int read(byte[] b, int off, int len) throws IOException {
            boolean ended = true;
            try {
                int n = in.read(b, off, len);
                ended = n < 0;
                return n;
            } finally {
                if (!ended) {
                    heard = true;
                } else if (!heard) {
                    late();
                }
            }
        }

        private static void late() {
            try {
                Thread.sleep(LATE_MS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }
}
