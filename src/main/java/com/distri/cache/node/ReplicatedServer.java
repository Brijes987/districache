package com.distri.cache.node;

import com.distri.cache.raft.FileRaftStorage;
import com.distri.cache.raft.RaftConfig;
import com.distri.cache.raft.RaftNode;
import com.distri.cache.raft.ReplicatedCache;
import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.Closeable;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * One member of a replicated cache group: a Raft node with its log on disk, talking to its peers over TCP, and
 * serving clients on a second port.
 *
 * <p>All state changes go through the Raft log, so every acknowledged write is on a majority of servers' disks. Reads
 * also go through the log (linearizable, but each read costs a log round trip). A server that is not the leader answers
 * {@code NOT_LEADER} with the leader's address when it knows it.
 *
 * <p>The group is fixed unless {@link #enableMembership} is called on every server: then a server can be added or removed
 * while the group runs (docs/MEMBERSHIP.md). The client port has no encryption and authenticates only if a client secret
 * is configured; peer links are authenticated by a shared secret if configured but are not encrypted.
 */
public final class ReplicatedServer implements AutoCloseable {

    /** Where one group member listens. */
    public record Member(String host, int peerPort, int clientPort) {}

    /**
     * @param id this server's id, a key of {@code members}
     * @param members every server in the group, including this one
     * @param dataDir where this server keeps its Raft state (created if missing)
     * @param peerSecret shared secret peers must prove they know, or null
     * @param clientSecret shared secret clients must prove they know, or null
     * @param raft timing, in ticks
     * @param tickMillis real time per tick
     * @param fsync force every log write to disk before acknowledging (leave on outside tests)
     */
    public record Config(int id, Map<Integer, Member> members, Path dataDir, byte[] peerSecret, byte[] clientSecret,
            RaftConfig raft, long tickMillis, boolean fsync, int cacheCapacity, long requestTimeoutMillis) {

        public Config {
            if (!members.containsKey(id)) {
                throw new IllegalArgumentException("members must include this server's id " + id);
            }
            members = Map.copyOf(members);
        }

        /** Election timeout 300 to 600 ms, heartbeat 60 ms, 10 000-entry cache, fsync on. */
        public static Config of(int id, Map<Integer, Member> members, Path dataDir) {
            return new Config(id, members, dataDir, null, null, new RaftConfig(30, 60, 6, 64, true, Set.of()), 10,
                    true, 10_000, 5_000);
        }

        public Config withSecrets(byte[] peerSecret, byte[] clientSecret) {
            return new Config(id, members, dataDir, peerSecret, clientSecret, raft, tickMillis, fsync, cacheCapacity,
                    requestTimeoutMillis);
        }

        public Config withTiming(RaftConfig raft, long tickMillis) {
            return new Config(id, members, dataDir, peerSecret, clientSecret, raft, tickMillis, fsync, cacheCapacity,
                    requestTimeoutMillis);
        }

        public Config withFsync(boolean fsync) {
            return new Config(id, members, dataDir, peerSecret, clientSecret, raft, tickMillis, fsync, cacheCapacity,
                    requestTimeoutMillis);
        }
    }

    private static final String CLIENT_ROLE = "raft-client";
    private static final int MAX_CLIENTS = 256;
    /** Up to this many queued client requests share one log append and fsync. */
    public static final int DEFAULT_MAX_BATCH = 256;

    private final Config config;
    private final Semaphore clientSlots = new Semaphore(MAX_CLIENTS);
    private final Set<Socket> clientSockets = ConcurrentHashMap.newKeySet();
    private FileRaftStorage storage;
    private ReplicatedCache cache;
    private PeerTransport transport;
    private NodeRuntime runtime;
    private ServerSocket clientListener;
    private volatile boolean closed;
    private volatile NodeMetrics metrics; // null: metrics off
    private int maxBatch = DEFAULT_MAX_BATCH;
    private ReplicatedCache.ReadMode readMode = ReplicatedCache.ReadMode.LOG;
    private javax.net.ssl.SSLContext tls; // null: plain TCP on both ports
    private boolean membership;
    private boolean joining;
    private volatile Map<Integer, Member> known = Map.of(); // everyone this server can reach, itself included

    public ReplicatedServer(Config config) {
        this.config = config;
    }

    /**
     * Publishes this server's Raft state and client-request numbers into {@code registry}. Call before
     * {@link #start()}. The Raft gauges read a snapshot that the node's own thread publishes after every step, so a
     * scrape never touches the (not thread-safe) Raft node; they can be a few milliseconds behind.
     */
    public synchronized ReplicatedServer enableMetrics(com.distri.cache.metrics.MetricsRegistry registry) {
        if (runtime != null) {
            throw new IllegalStateException("call enableMetrics before start()");
        }
        this.metrics = new NodeMetrics(registry, this);
        return this;
    }

    /** Group commit size: 1 = every request is written and fsynced alone. Call before {@link #start()}. */
    public synchronized ReplicatedServer setMaxBatch(int maxBatch) {
        if (runtime != null) {
            throw new IllegalStateException("call setMaxBatch before start()");
        }
        if (maxBatch <= 0) {
            throw new IllegalArgumentException("maxBatch must be positive");
        }
        this.maxBatch = maxBatch;
        return this;
    }

    /**
     * Encrypts both ports with TLS. The peer port then also requires every connecting server to present a certificate
     * the context trusts; the client port only authenticates this server to the client. The shared-secret handshakes
     * still run on top. Call before {@link #start()}; see {@link com.distri.cache.server.Tls#mutualContext}.
     */
    public synchronized ReplicatedServer setTls(javax.net.ssl.SSLContext context) {
        if (runtime != null) {
            throw new IllegalStateException("call setTls before start()");
        }
        this.tls = java.util.Objects.requireNonNull(context);
        return this;
    }

    /**
     * How GETs are made linearizable: through the log (default) or by read-index (a heartbeat round, no log write).
     * Call before {@link #start()}.
     */
    public synchronized ReplicatedServer setReadMode(ReplicatedCache.ReadMode mode) {
        if (runtime != null) {
            throw new IllegalStateException("call setReadMode before start()");
        }
        this.readMode = java.util.Objects.requireNonNull(mode);
        return this;
    }

    /**
     * Allows servers to be added to and removed from the running group (see docs/MEMBERSHIP.md). Give every server of the
     * group the same setting. Call before {@link #start()}.
     *
     * @param joining true for a server that is NEW to a running group: {@code Config.members} is then only the addresses of
     *     some existing servers (to be reached until this one has learnt the group from its leader) plus this server; it
     *     takes part in nothing until a leader adds it. Use false for the servers that start the group, and for any server
     *     restarted later: a restarted server reads the membership from its own disk.
     */
    public synchronized ReplicatedServer enableMembership(boolean joining) {
        if (runtime != null) {
            throw new IllegalStateException("call enableMembership before start()");
        }
        this.membership = true;
        this.joining = joining;
        return this;
    }

    /** The text the membership entries keep for a server: how to reach it. */
    static String encodeMember(Member m) {
        return m.host() + ":" + m.peerPort() + ":" + m.clientPort();
    }

    /** Inverse of {@link #encodeMember}; null if the text is not "host:peerPort:clientPort". */
    static Member decodeMember(String text) {
        int last = text.lastIndexOf(':');
        int middle = last <= 0 ? -1 : text.lastIndexOf(':', last - 1);
        if (middle <= 0) {
            return null;
        }
        try {
            int peerPort = Integer.parseInt(text.substring(middle + 1, last));
            int clientPort = Integer.parseInt(text.substring(last + 1));
            if (peerPort < 1 || peerPort > 65535 || clientPort < 1 || clientPort > 65535 || peerPort == clientPort) {
                return null;
            }
            return new Member(text.substring(0, middle), peerPort, clientPort);
        } catch (NumberFormatException e) {
            return null;
        }
    }

    /** Runs on the Raft thread (and once while the node is built): the servers this one must reach changed. */
    private void peersChanged(Map<Integer, String> peers) {
        Member self = config.members().get(config.id());
        Map<Integer, Member> others = new HashMap<>();
        for (Map.Entry<Integer, String> e : peers.entrySet()) {
            Member m = decodeMember(e.getValue());
            if (m != null) {
                others.put(e.getKey(), m);
            }
        }
        if (others.isEmpty() && joining) {
            for (Map.Entry<Integer, Member> e : config.members().entrySet()) {
                if (e.getKey() != config.id()) {
                    others.put(e.getKey(), e.getValue()); // not told anything yet: the servers it was started with
                }
            }
        }
        Map<Integer, Member> view = new HashMap<>(others);
        view.put(config.id(), self);
        known = Map.copyOf(view);
        Map<Integer, InetSocketAddress> addresses = new HashMap<>();
        for (Map.Entry<Integer, Member> e : others.entrySet()) {
            addresses.put(e.getKey(), new InetSocketAddress(e.getValue().host(), e.getValue().peerPort()));
        }
        transport.setPeers(addresses);
    }

    public void start() throws IOException {
        Member self = config.members().get(config.id());
        storage = new FileRaftStorage(config.dataDir(), config.fsync());
        try {
            Map<Integer, InetSocketAddress> peerAddresses = new HashMap<>();
            List<Integer> peerIds = new ArrayList<>();
            for (Map.Entry<Integer, Member> e : config.members().entrySet()) {
                if (e.getKey() != config.id()) {
                    peerAddresses.put(e.getKey(), new InetSocketAddress(e.getValue().host(), e.getValue().peerPort()));
                    peerIds.add(e.getKey());
                }
            }
            cache = new ReplicatedCache(config.cacheCapacity(), 10_000, System::currentTimeMillis);
            transport = new PeerTransport(config.id(), peerAddresses, config.peerSecret(),
                    (from, message) -> runtime.deliver(from, message), tls);
            known = Map.copyOf(config.members());
            RaftNode node;
            if (membership) {
                Map<Integer, String> initial = new HashMap<>();
                if (!joining) {
                    for (Map.Entry<Integer, Member> e : config.members().entrySet()) {
                        initial.put(e.getKey(), encodeMember(e.getValue()));
                    }
                }
                node = new RaftNode(config.id(), new com.distri.cache.raft.Membership.Config(initial), storage, transport,
                        cache, config.raft().withMembership(true), new Random(System.nanoTime() ^ config.id()));
                node.setMembershipListener(this::peersChanged);
            } else {
                node = new RaftNode(config.id(), peerIds, storage, transport, cache, config.raft(),
                        new Random(System.nanoTime() ^ config.id()));
            }
            cache.attach(node);
            cache.setReadMode(readMode);
            runtime = new NodeRuntime(node, cache, config.tickMillis(), maxBatch, this::close);
            transport.start(self.host(), self.peerPort());
            clientListener = new ServerSocket();
            clientListener.setReuseAddress(true);
            clientListener.bind(new InetSocketAddress(InetAddress.getByName(self.host()), self.clientPort()));
            runtime.start();
            Thread accept = new Thread(this::acceptClients, "raft-clients-" + config.id());
            accept.setDaemon(true);
            accept.start();
        } catch (IOException | RuntimeException e) {
            closeQuietly();
            throw e;
        }
    }

    /** For tests and experiments only: see {@link ReplicatedCache#setSnapshotDelayMillisForTesting}. Call after start(). */
    public void setSnapshotDelayMillisForTesting(long millis) {
        ReplicatedCache c = cache;
        if (c == null) {
            throw new IllegalStateException("call after start()");
        }
        c.setSnapshotDelayMillisForTesting(millis);
    }

    NodeRuntime runtimeForMetrics() {
        return runtime;
    }

    public int id() {
        return config.id();
    }

    public int peerPort() {
        return transport.port();
    }

    public int clientPort() {
        return clientListener.getLocalPort();
    }

    public boolean isLeader() {
        return runtime != null && runtime.role() == RaftNode.Role.LEADER && !closed;
    }

    public long term() {
        return runtime.term();
    }

    public long commitIndex() {
        return runtime.commitIndex();
    }

    /**
     * Test hook: cut this server off from these peers (both directions) while its client port keeps working, which
     * is what a network partition looks like. Pass an empty set to heal. Not for production use.
     */
    public void blockPeers(Set<Integer> peers) {
        transport.block(peers);
    }

    /**
     * Test hook: a one-way cut. This server's messages to {@code outgoing} and messages it would receive from
     * {@code incoming} are dropped; the other directions keep working. Pass two empty sets to heal. Not for production use.
     */
    public void blockPeers(Set<Integer> outgoing, Set<Integer> incoming) {
        transport.block(outgoing, incoming);
    }

    /** True if the server stopped itself after an unexpected error. */
    public boolean failed() {
        return runtime != null && runtime.failed();
    }

    /** This server's own copy of the data, read on the Raft thread. For tests and diagnostics. */
    public Map<String, String> localContents() throws InterruptedException {
        return runtime.inspect(cache::contents);
    }

    // ------------------------------------------------------------------ clients

    private void acceptClients() {
        while (!closed) {
            Socket socket;
            try {
                socket = clientListener.accept();
            } catch (IOException e) {
                return;
            }
            if (!clientSlots.tryAcquire()) {
                closeQuietly(socket);
                continue;
            }
            Thread t = new Thread(() -> {
                try {
                    serveClient(socket);
                } finally {
                    clientSlots.release();
                    clientSockets.remove(socket);
                    closeQuietly(socket);
                }
            }, "raft-client-conn-" + config.id());
            t.setDaemon(true);
            t.start();
        }
    }

    private void serveClient(Socket socket) {
        try {
            clientSockets.add(socket);
            socket.setTcpNoDelay(true);
            socket.setSoTimeout(3_000);
            Socket io = tls == null ? socket : com.distri.cache.server.Tls.acceptTls(tls, socket, false);
            DataInputStream in = new DataInputStream(new BufferedInputStream(io.getInputStream()));
            DataOutputStream out = new DataOutputStream(new BufferedOutputStream(io.getOutputStream()));
            byte[] hello = Frames.read(in, 256);
            if (hello.length < 4 || !CLIENT_ROLE.equals(new String(hello, 0, hello.length - 4,
                    java.nio.charset.StandardCharsets.UTF_8))) {
                return;
            }
            Handshake.accept(in, out, config.clientSecret(), CLIENT_ROLE, 0);
            socket.setSoTimeout(0);
            while (!closed) {
                ClientProtocol.Request request;
                try {
                    request = ClientProtocol.decodeRequest(Frames.read(in, 16 * 1024 * 1024));
                } catch (java.io.EOFException e) {
                    return;
                }
                ClientProtocol.Response response = handle(request);
                Frames.write(out, ClientProtocol.encode(response));
                out.flush();
            }
        } catch (IOException e) {
            // client went away, failed the handshake or sent garbage: drop the connection
        }
    }

    private ClientProtocol.Response handle(ClientProtocol.Request r) {
        NodeMetrics m = metrics;
        long startedAt = m != null ? System.nanoTime() : 0;
        ClientProtocol.Response response = handleRequest(r);
        if (m != null) {
            m.record(r, response, System.nanoTime() - startedAt);
        }
        return response;
    }

    private ClientProtocol.Response handleRequest(ClientProtocol.Request r) {
        CompletableFuture<ReplicatedCache.Reply> future;
        try {
            future = runtime.call(() -> switch (r.op()) {
                case ClientProtocol.SET -> cache.set(r.clientId(), r.seq(), r.key(), r.value(), r.ttlMillis());
                case ClientProtocol.DEL -> cache.delete(r.clientId(), r.seq(), r.key());
                case ClientProtocol.TRANSFER -> transfer(r.key());
                case ClientProtocol.ADD_SERVER -> addServer(r.key(), r.value());
                case ClientProtocol.REMOVE_SERVER -> removeServer(r.key());
                case ClientProtocol.MEMBERS -> members();
                default -> cache.get(r.clientId(), r.seq(), r.key());
            });
            ReplicatedCache.Reply reply = future.get(config.requestTimeoutMillis(), TimeUnit.MILLISECONDS);
            return switch (reply.kind()) {
                case OK -> new ClientProtocol.Response(ClientProtocol.OK, reply.found(),
                        reply.value() == null ? "" : reply.value(), "", "");
                case NOT_LEADER -> new ClientProtocol.Response(ClientProtocol.NOT_LEADER, false, "",
                        addressOf(reply.leaderHint()), "");
                case UNKNOWN -> new ClientProtocol.Response(ClientProtocol.UNKNOWN, false, "", "", "");
                case STALE -> new ClientProtocol.Response(ClientProtocol.STALE, false, "", "", "");
            };
        } catch (TimeoutException e) {
            // no answer in time (for example this leader lost its majority): the outcome is unknown, so say so
            return new ClientProtocol.Response(ClientProtocol.UNKNOWN, false, "", "", "");
        } catch (ExecutionException e) {
            Throwable cause = e.getCause() == null ? e : e.getCause();
            if (cause instanceof BusyException) {
                return new ClientProtocol.Response(ClientProtocol.BUSY, false, "", "", String.valueOf(cause.getMessage()));
            }
            return new ClientProtocol.Response(ClientProtocol.ERROR, false, "", "", String.valueOf(cause.getMessage()));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return new ClientProtocol.Response(ClientProtocol.UNKNOWN, false, "", "", "");
        }
    }

    /** Runs on the Raft thread. OK with found=true: a transfer started; OK with found=false: already the leader. */
    private CompletableFuture<ReplicatedCache.Reply> transfer(String target) {
        int id;
        try {
            id = Integer.parseInt(target);
        } catch (NumberFormatException e) {
            return CompletableFuture.failedFuture(new IllegalArgumentException("not a server id: " + target));
        }
        RaftNode node = runtime.raftNodeForServer();
        return switch (node.transferLeadership(id)) {
            case STARTED -> CompletableFuture.completedFuture(
                    new ReplicatedCache.Reply(ReplicatedCache.Kind.OK, true, null, node.id()));
            case ALREADY_LEADER -> CompletableFuture.completedFuture(
                    new ReplicatedCache.Reply(ReplicatedCache.Kind.OK, false, null, node.id()));
            case NOT_LEADER -> CompletableFuture.completedFuture(
                    new ReplicatedCache.Reply(ReplicatedCache.Kind.NOT_LEADER, false, null, node.leaderId()));
            case NOT_A_PEER -> CompletableFuture.failedFuture(
                    new IllegalArgumentException("server " + id + " is not a member of this group"));
        };
    }

    /** A membership change that cannot start yet but can be retried. */
    private static final class BusyException extends RuntimeException {
        BusyException(String message) {
            super(message, null, false, false);
        }
    }

    private static int parseServerId(String text) {
        try {
            return Integer.parseInt(text.trim());
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("not a server id: " + text);
        }
    }

    private CompletableFuture<ReplicatedCache.Reply> ok(boolean found, String value) {
        return CompletableFuture.completedFuture(new ReplicatedCache.Reply(ReplicatedCache.Kind.OK, found, value, -1));
    }

    private CompletableFuture<ReplicatedCache.Reply> refuse(RaftNode.ChangeResult result, int serverId) {
        return switch (result) {
            case NOT_LEADER -> CompletableFuture.completedFuture(new ReplicatedCache.Reply(
                    ReplicatedCache.Kind.NOT_LEADER, false, null, runtime.raftNodeForServer().leaderId()));
            case BUSY -> CompletableFuture.failedFuture(new BusyException(
                    "a membership change is already in progress, or this leader has not yet committed an entry of its own term"));
            case DISABLED -> CompletableFuture.failedFuture(new IllegalArgumentException(
                    "membership changes are not enabled on this server (start every server with --membership)"));
            case LAST_MEMBER -> CompletableFuture.failedFuture(new IllegalArgumentException(
                    "server " + serverId + " is the only member; removing it would leave a group nobody could lead"));
            default -> CompletableFuture.failedFuture(new IllegalStateException("unexpected result " + result));
        };
    }

    /** Runs on the Raft thread. OK found=true: the addition started (the server is caught up first, then made a voter); found=false: already a voter. */
    private CompletableFuture<ReplicatedCache.Reply> addServer(String idText, String addressText) {
        int id = parseServerId(idText);
        if (decodeMember(addressText) == null) {
            return CompletableFuture.failedFuture(new IllegalArgumentException(
                    "bad address '" + addressText + "', expected host:peerPort:clientPort"));
        }
        RaftNode.ChangeResult result = runtime.raftNodeForServer().addServer(id, addressText);
        return switch (result) {
            case STARTED -> ok(true, null);
            case ALREADY_MEMBER -> ok(false, null);
            default -> refuse(result, id);
        };
    }

    /** Runs on the Raft thread. OK found=true: the removal started; found=false: that server is not a voter. */
    private CompletableFuture<ReplicatedCache.Reply> removeServer(String idText) {
        int id = parseServerId(idText);
        RaftNode.ChangeResult result = runtime.raftNodeForServer().removeServer(id);
        return switch (result) {
            case STARTED -> ok(true, null);
            case NOT_A_MEMBER -> ok(false, null);
            default -> refuse(result, id);
        };
    }

    /** Runs on the Raft thread. Only a voter answers (any voter, not only the leader). The reply's text is "voters;learners;pending": voters as id=host:peerPort:clientPort,... */
    private CompletableFuture<ReplicatedCache.Reply> members() {
        RaftNode node = runtime.raftNodeForServer();
        if (!node.isMember()) {
            // a joiner not yet added, or a server that was removed: its view is empty or stale, so send the client elsewhere
            return CompletableFuture.completedFuture(new ReplicatedCache.Reply(
                    ReplicatedCache.Kind.NOT_LEADER, false, null, node.leaderId()));
        }
        StringBuilder voters = new StringBuilder();
        for (Map.Entry<Integer, String> e : node.members().entrySet()) {
            if (voters.length() > 0) {
                voters.append(',');
            }
            voters.append(e.getKey()).append('=').append(e.getValue());
        }
        StringBuilder learners = new StringBuilder();
        for (int id : node.learnerIds()) {
            if (learners.length() > 0) {
                learners.append(',');
            }
            learners.append(id);
        }
        return ok(node.isMember(), voters + ";" + learners + ";" + (node.configChangePending() ? "1" : "0"));
    }

    /** True if this server votes in the group it knows of (false for a joiner that has not been added, or a removed server). */
    public boolean isMember() {
        return runtime != null && runtime.isMember();
    }

    /** The voters this server knows of, by id (empty before a joiner has learnt the group). A snapshot published by the Raft thread. */
    public java.util.Set<Integer> memberIds() {
        return runtime == null ? java.util.Set.of() : runtime.memberIds();
    }

    private String addressOf(int id) {
        Member m = known.get(id);
        if (m == null) {
            m = config.members().get(id);
        }
        return m == null ? "" : m.host() + ":" + m.clientPort();
    }

    // ------------------------------------------------------------------ lifecycle

    /** Stops abruptly, as a crash would: no goodbye to peers or clients. The log on disk stays as it is. */
    @Override
    public void close() {
        if (closed) {
            return;
        }
        closed = true;
        closeQuietly();
    }

    private void closeQuietly() {
        closed = true;
        closeQuietly(clientListener);
        for (Socket s : clientSockets) {
            closeQuietly(s);
        }
        if (transport != null) {
            transport.close();
        }
        if (runtime != null) {
            runtime.close();
        }
        if (cache != null) {
            cache.abandonPending();
            cache.close();
        }
        try {
            if (storage != null) {
                storage.close();
            }
        } catch (IOException ignored) {
            // nothing useful to do
        }
    }

    private static void closeQuietly(Closeable c) {
        try {
            if (c != null) {
                c.close();
            }
        } catch (IOException ignored) {
            // nothing useful to do
        }
    }
}
