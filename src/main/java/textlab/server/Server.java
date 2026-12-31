package textlab.server;
import textlab.storage.FileStore;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.StandardSocketOptions;
import java.nio.channels.AsynchronousChannelGroup;
import java.nio.channels.AsynchronousServerSocketChannel;
import java.nio.channels.AsynchronousSocketChannel;
import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

public final class Server implements AutoCloseable {
    private static final System.Logger LOG = System.getLogger(Server.class.getName());
    private static final int MAX_CONNECTIONS = 128;
    private final FileStore store;
    private final AsynchronousChannelGroup network;
    private final AsynchronousServerSocketChannel listener;
    private final ExecutorService sessions = Executors.newThreadPerTaskExecutor(
            Thread.ofVirtual().name("textlab-session-", 0).factory());
    private final Set<AsynchronousSocketChannel> clients = new HashSet<>();
    private final AtomicBoolean serving = new AtomicBoolean();
    private volatile boolean stopping;

    public Server(FileStore store, InetSocketAddress address) throws IOException {
        this.store = store;
        network = AsynchronousChannelGroup.withFixedThreadPool(2,
                Thread.ofPlatform().name("textlab-network-", 0).factory());
        try {
            listener = AsynchronousServerSocketChannel.open(network).bind(address, MAX_CONNECTIONS);
        } catch (IOException | RuntimeException e) {
            network.shutdownNow();
            sessions.close();
            throw e;
        }
    }

    public InetSocketAddress address() throws IOException {
        return (InetSocketAddress) listener.getLocalAddress();
    }

    public void serve() throws IOException, InterruptedException {
        if (!serving.compareAndSet(false, true)) {
            throw new IllegalStateException("Server already started");
        }
        while (!stopping) {
            AsynchronousSocketChannel client;
            try {
                client = listener.accept().get();
            } catch (ExecutionException e) {
                if (stopping) {
                    break;
                }
                throw new IOException("Cannot accept connection", e.getCause());
            }
            synchronized (clients) {
                if (stopping || clients.size() >= MAX_CONNECTIONS) {
                    closeChannel(client);
                    continue;
                }
                try {
                    client.setOption(StandardSocketOptions.TCP_NODELAY, true);
                    client.setOption(StandardSocketOptions.SO_SNDBUF, 64 * 1024);
                } catch (IOException e) {
                    closeChannel(client);
                    continue;
                }
                clients.add(client);
                sessions.execute(() -> {
                    try {
                        new Session(client, store).run();
                    } finally {
                        closeChannel(client);
                        synchronized (clients) {
                            clients.remove(client);
                        }
                    }
                });
            }
        }
    }

    public void stop() {
        synchronized (clients) {
            if (stopping) {
                return;
            }
            stopping = true;
            closeChannel(listener);
            clients.forEach(Server::closeChannel);
        }
    }

    @Override
    public void close() throws IOException, InterruptedException {
        stop();
        sessions.close();
        network.shutdownNow();
        network.awaitTermination(5, TimeUnit.SECONDS);
    }

    private static void closeChannel(java.nio.channels.Channel channel) {
        try {
            channel.close();
        } catch (IOException e) {
            LOG.log(System.Logger.Level.DEBUG, "Channel close failed", e);
        }
    }
}
