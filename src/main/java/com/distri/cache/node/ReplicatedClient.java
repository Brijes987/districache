package com.distri.cache.node;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.security.SecureRandom;
import java.util.List;
import java.util.Optional;

/**
 * A client of a {@link ReplicatedServer} group that finds the leader, follows redirects and retries safely.
 *
 * <p>Every operation gets a sequence number once, and every retry of it (after a lost reply, a crashed leader, a
 * redirect) reuses that number. The servers remember the last number executed for this client, so a retry returns the
 * stored answer instead of running again: <b>each operation takes effect at most once</b>. If the whole deadline passes
 * without an answer, {@link ReplicatedClientException#outcomeUnknown()} tells the caller the operation may or may not
 * have happened.
 *
 * <p>One operation at a time per client; methods are synchronised. Use one client per thread for concurrency, because
 * the exactly-once guarantee relies on a client having a single request in flight. The group's servers are
 * identified by their client-port addresses.
 */
public final class ReplicatedClient implements AutoCloseable {

    private static final String ROLE = "raft-client";
    private static final SecureRandom RANDOM = new SecureRandom();

    private List<InetSocketAddress> servers;
    private final byte[] secret;
    private final javax.net.ssl.SSLContext tls; // null: plain TCP
    private final long operationTimeoutMillis;
    private final long clientId;
    private long seq;
    private int target;
    private Socket socket;
    private DataInputStream in;
    private DataOutputStream out;

    public ReplicatedClient(List<InetSocketAddress> servers) {
        this(servers, null, 15_000);
    }

    /**
     * @param secret the group's client secret, or null
     * @param operationTimeoutMillis how long one operation keeps retrying before giving up
     */
    public ReplicatedClient(List<InetSocketAddress> servers, byte[] secret, long operationTimeoutMillis) {
        this(servers, secret, operationTimeoutMillis, null);
    }

    /**
     * @param tls if not null, connections use TLS: the server's certificate must be trusted by this context and match
     *     the host name in the address ({@link com.distri.cache.server.Tls#clientContext})
     */
    public ReplicatedClient(List<InetSocketAddress> servers, byte[] secret, long operationTimeoutMillis,
            javax.net.ssl.SSLContext tls) {
        this.tls = tls;
        if (servers.isEmpty()) {
            throw new IllegalArgumentException("at least one server address is required");
        }
        if (operationTimeoutMillis <= 0) {
            throw new IllegalArgumentException("operationTimeoutMillis must be positive");
        }
        this.servers = List.copyOf(servers);
        this.secret = secret == null ? null : secret.clone();
        this.operationTimeoutMillis = operationTimeoutMillis;
        this.clientId = RANDOM.nextLong() & Long.MAX_VALUE; // a random positive id, unique in practice
        this.target = RANDOM.nextInt(servers.size());
    }

    public synchronized void set(String key, String value) throws ReplicatedClientException {
        set(key, value, -1);
    }

    /** @param ttlMillis time to live in milliseconds, or -1 for none */
    public synchronized void set(String key, String value, long ttlMillis) throws ReplicatedClientException {
        check(key, "key");
        check(value, "value");
        execute(ClientProtocol.SET, key, value, ttlMillis);
    }

    public synchronized Optional<String> get(String key) throws ReplicatedClientException {
        check(key, "key");
        ClientProtocol.Response r = execute(ClientProtocol.GET, key, "", -1);
        return r.found() ? Optional.of(r.value()) : Optional.empty();
    }

    /** @return true if the key existed and was removed */
    public synchronized boolean delete(String key) throws ReplicatedClientException {
        check(key, "key");
        return execute(ClientProtocol.DEL, key, "", -1).found();
    }

    /**
     * Asks the leader to hand leadership to the server with id {@code serverId} (see
     * {@link com.distri.cache.raft.RaftNode#transferLeadership}). Returns once the leader has accepted the request, which
     * is before the handover has happened.
     *
     * @return true if a transfer was started, false if that server is already the leader
     */
    public synchronized boolean transferLeadership(int serverId) throws ReplicatedClientException {
        return execute(ClientProtocol.TRANSFER, Integer.toString(serverId), "", -1).found();
    }

    /** What a server knows of the group: see {@link #members()}. */
    public record Members(java.util.Map<Integer, ReplicatedServer.Member> voters, java.util.Set<Integer> learners,
            boolean changePending, boolean answeringServerVotes) {}

    /**
     * Asks the leader to add a server (docs/MEMBERSHIP.md). The new server must already be running as a joiner. The leader first
     * catches it up as a non-voting learner and makes it a voter when it is level, so this returns BEFORE the server votes:
     * poll {@link #members()} to see it appear in {@code voters}. A leader that cannot start a change yet is retried until
     * the deadline.
     *
     * @return true if the addition started, false if the server is already a voter
     */
    public synchronized boolean addServer(int serverId, String host, int peerPort, int clientPort)
            throws ReplicatedClientException {
        String address = host + ":" + peerPort + ":" + clientPort;
        boolean started = execute(ClientProtocol.ADD_SERVER, Integer.toString(serverId), address, -1).found();
        InetSocketAddress clientAddress = new InetSocketAddress(host, clientPort);
        if (!servers.contains(clientAddress)) {
            List<InetSocketAddress> grown = new java.util.ArrayList<>(servers);
            grown.add(clientAddress); // so a redirect to it, once it leads, can be followed
            servers = List.copyOf(grown);
        }
        return started;
    }

    /**
     * Asks the leader to remove a server from the voters. The leader may be the one removed: it keeps leading until the removal
     * commits and then hands over. Returns when the removal has started, not when it has committed.
     *
     * @return true if the removal started, false if that server is not a voter
     */
    public synchronized boolean removeServer(int serverId) throws ReplicatedClientException {
        return execute(ClientProtocol.REMOVE_SERVER, Integer.toString(serverId), "", -1).found();
    }

    /** The membership as the voter this client is talking to sees it (a follower can be a little behind the leader; a server that is not a voter sends the client elsewhere). */
    public synchronized Members members() throws ReplicatedClientException {
        ClientProtocol.Response r = execute(ClientProtocol.MEMBERS, "", "", -1);
        String[] parts = r.value().split(";", -1);
        if (parts.length != 3) {
            throw new ReplicatedClientException("malformed membership answer: " + r.value(), false, null);
        }
        java.util.Map<Integer, ReplicatedServer.Member> voters = new java.util.TreeMap<>();
        if (!parts[0].isEmpty()) {
            for (String entry : parts[0].split(",")) {
                String[] idAndAddress = entry.split("=", 2);
                ReplicatedServer.Member m = idAndAddress.length == 2 ? ReplicatedServer.decodeMember(idAndAddress[1]) : null;
                if (m == null) {
                    throw new ReplicatedClientException("malformed membership answer: " + r.value(), false, null);
                }
                voters.put(Integer.parseInt(idAndAddress[0]), m);
            }
        }
        java.util.Set<Integer> learners = new java.util.TreeSet<>();
        if (!parts[1].isEmpty()) {
            for (String id : parts[1].split(",")) {
                learners.add(Integer.parseInt(id));
            }
        }
        return new Members(java.util.Collections.unmodifiableMap(voters), java.util.Collections.unmodifiableSet(learners),
                parts[2].equals("1"), r.found());
    }

    /**
     * Replaces this client's list of servers with the voters' client addresses, as the server it is talking to knows them. Call
     * it now and then if servers are added and removed, so that the client can find a leader that was not in the list it started with.
     */
    public synchronized void refreshServers() throws ReplicatedClientException {
        Members m = members();
        if (m.voters().isEmpty()) {
            return;
        }
        List<InetSocketAddress> fresh = new java.util.ArrayList<>();
        for (ReplicatedServer.Member v : m.voters().values()) {
            fresh.add(new InetSocketAddress(v.host(), v.clientPort()));
        }
        disconnect();
        servers = List.copyOf(fresh);
        target = RANDOM.nextInt(servers.size());
    }

    public long clientId() {
        return clientId;
    }

    private static void check(String s, String what) {
        if (s == null) {
            throw new IllegalArgumentException(what + " must not be null");
        }
    }

    private ClientProtocol.Response execute(byte op, String key, String value, long ttl)
            throws ReplicatedClientException {
        long number = ++seq; // allocated once; every retry below reuses it
        long deadline = System.nanoTime() + operationTimeoutMillis * 1_000_000;
        boolean sent = false;
        Throwable lastProblem = null;
        long pause = 20;
        while (System.nanoTime() < deadline) {
            if (Thread.currentThread().isInterrupted()) {
                disconnect();
                throw new ReplicatedClientException("interrupted"
                        + (sent ? "; the operation may or may not have been executed" : ""), sent, null);
            }
            try {
                connect(target);
                long remainingMillis = Math.max(1, (deadline - System.nanoTime()) / 1_000_000);
                socket.setSoTimeout((int) Math.min(remainingMillis, 8_000));
                Frames.write(out, ClientProtocol.encode(
                        new ClientProtocol.Request(op, clientId, number, key, value, ttl)));
                out.flush();
                sent = true;
                ClientProtocol.Response response = ClientProtocol.decodeResponse(Frames.read(in));
                switch (response.status()) {
                    case ClientProtocol.OK:
                        lastAnsweredBy = servers.get(target);
                        return response;
                    case ClientProtocol.NOT_LEADER:
                        int hinted = indexOf(response.hint());
                        if (hinted >= 0) {
                            target = hinted;
                            pause = 20;
                        } else {
                            target = (target + 1) % servers.size();
                            sleep(pause);
                            pause = Math.min(pause * 2, 400);
                        }
                        break;
                    case ClientProtocol.UNKNOWN:
                    case ClientProtocol.BUSY:
                        sleep(pause);
                        pause = Math.min(pause * 2, 400);
                        break;
                    case ClientProtocol.ERROR:
                        throw new ReplicatedClientException("the server rejected the request: " + response.message(),
                                false, null);
                    default:
                        throw new IllegalStateException("server answered STALE to a request this client had just "
                                + "numbered; the client id is not unique or the client is used from two threads");
                }
            } catch (ReplicatedClientException e) {
                throw e; // a definite answer from the server (a refused request): retrying cannot change it
            } catch (IOException e) {
                lastProblem = e;
                disconnect();
                target = (target + 1) % servers.size();
                sleep(pause);
                pause = Math.min(pause * 2, 400);
            }
        }
        disconnect();
        target = (target + 1) % servers.size(); // the server we were stuck on may be cut off: try another next time
        throw new ReplicatedClientException("no answer within " + operationTimeoutMillis + " ms"
                + (lastProblem == null ? "" : " (last problem: " + lastProblem + ")")
                + (sent ? "; the operation may or may not have been executed" : ""), sent, lastProblem);
    }

    private int indexOf(String hint) {
        if (hint.isEmpty()) {
            return -1;
        }
        for (int i = 0; i < servers.size(); i++) {
            InetSocketAddress a = servers.get(i);
            if ((a.getHostString() + ":" + a.getPort()).equals(hint)) {
                return i;
            }
        }
        return -1;
    }

    private void connect(int index) throws IOException {
        if (socket != null && socket.isConnected() && !socket.isClosed() && connectedTo == index) {
            return;
        }
        disconnect();
        Socket s = new Socket();
        try {
            s.connect(servers.get(index), 500);
            s.setTcpNoDelay(true);
            s.setSoTimeout(3_000);
            InetSocketAddress address = servers.get(index);
            Socket io = tls == null ? s
                    : com.distri.cache.server.Tls.connectTls(tls, s, address.getHostString(), address.getPort());
            DataInputStream newIn = new DataInputStream(new BufferedInputStream(io.getInputStream()));
            DataOutputStream newOut = new DataOutputStream(new BufferedOutputStream(io.getOutputStream()));
            byte[] role = ROLE.getBytes(StandardCharsets.UTF_8);
            newOut.writeInt(role.length + 4);
            newOut.write(role);
            newOut.writeInt(0);
            newOut.flush();
            Handshake.connect(newIn, newOut, secret, ROLE, 0);
            socket = io;
            in = newIn;
            out = newOut;
            connectedTo = index;
        } catch (IOException e) {
            try {
                s.close();
            } catch (IOException ignored) {
                // already failing
            }
            throw e;
        }
    }

    private int connectedTo = -1;
    private InetSocketAddress lastAnsweredBy;

    /**
     * The server that gave the most recent successful answer. Every successful answer comes from the leader, so after
     * an operation this is the leader's client address; null before the first success.
     */
    public synchronized InetSocketAddress lastAnsweredBy() {
        return lastAnsweredBy;
    }

    private void disconnect() {
        if (socket != null) {
            try {
                socket.close();
            } catch (IOException ignored) {
                // nothing useful to do
            }
        }
        socket = null;
        connectedTo = -1;
    }

    private static void sleep(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    @Override
    public synchronized void close() {
        disconnect();
    }
}
