package com.distri.cache.node;

import static com.distri.cache.metrics.MetricsText.value;
import static org.junit.jupiter.api.Assertions.*;

import com.distri.cache.metrics.MetricsRegistry;
import com.distri.cache.raft.RaftMessage;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

/** Adding and removing servers on real servers over real sockets, with real files. */
class MembershipClusterTest {

    private static TestCluster cluster(int capacity, int initial) throws IOException {
        TestCluster c = new TestCluster(capacity, initial);
        c.membership = true;
        return c;
    }

    private static boolean addNew(TestCluster cluster, ReplicatedClient client, int id) throws Exception {
        cluster.startJoiner(id);
        ReplicatedServer.Member m = cluster.members.get(id);
        return client.addServer(id, m.host(), m.peerPort(), m.clientPort());
    }

    private static void awaitVoters(ReplicatedClient client, Set<Integer> want, long timeoutMillis) throws Exception {
        TestCluster.await(() -> {
            try {
                ReplicatedClient.Members m = client.members();
                return m.voters().keySet().equals(want) && !m.changePending();
            } catch (ReplicatedClientException e) {
                return false;
            }
        }, timeoutMillis, () -> "the voters to become " + want);
    }

    // ------------------------------------------------------------------ wire and transport

    @Test
    void theMembershipRequestsRoundTripAndTheAddressTextIsChecked() throws IOException {
        for (byte op : new byte[] {ClientProtocol.ADD_SERVER, ClientProtocol.REMOVE_SERVER, ClientProtocol.MEMBERS}) {
            ClientProtocol.Request r = new ClientProtocol.Request(op, 5, 1, "3", "h:1:2", -1);
            assertEquals(r, ClientProtocol.decodeRequest(ClientProtocol.encode(r)));
        }
        assertThrows(IOException.class, () -> ClientProtocol.decodeRequest(
                ClientProtocol.encode(new ClientProtocol.Request((byte) 8, 5, 1, "3", "", -1))));
        ReplicatedServer.Member m = new ReplicatedServer.Member("10.0.0.7", 7000, 7100);
        assertEquals(m, ReplicatedServer.decodeMember(ReplicatedServer.encodeMember(m)));
        assertEquals(new ReplicatedServer.Member("::1", 7000, 7100), ReplicatedServer.decodeMember("::1:7000:7100"));
        for (String bad : new String[] {"", "host", "host:1", "host:1:2:x", ":1:2", "host:0:2", "host:1:70000", "host:5:5", "host:a:b"}) {
            assertNull(ReplicatedServer.decodeMember(bad), bad);
        }
    }

    @Test
    void aTransportFollowsTheGroupAsServersAreAddedAndRemoved() throws Exception {
        List<String> gotB = new CopyOnWriteArrayList<>();
        PeerTransport b = new PeerTransport(1, Map.of(0, new InetSocketAddress("127.0.0.1", 1)), null,
                (from, message) -> gotB.add(from + ":" + message));
        b.start("127.0.0.1", 0);
        PeerTransport a = new PeerTransport(0, Map.of(), null, (from, message) -> { });
        a.start("127.0.0.1", 0);
        try {
            assertEquals(Set.of(), a.peerIds());
            RaftMessage ping = new RaftMessage.TimeoutNow(3);
            a.send(1, ping); // nobody to send to: dropped, no error
            b.setPeers(Map.of(0, new InetSocketAddress("127.0.0.1", a.port())));
            a.setPeers(Map.of(0, new InetSocketAddress("127.0.0.1", 1), 1, new InetSocketAddress("127.0.0.1", b.port())));
            assertEquals(Set.of(1), a.peerIds(), "its own id is ignored");
            TestCluster.await(() -> {
                a.send(1, ping);
                return !gotB.isEmpty();
            }, 5_000, "the message to arrive once the peer was added");
            a.setPeers(Map.of());
            assertEquals(Set.of(), a.peerIds());
            Thread.sleep(300);
            gotB.clear();
            a.send(1, ping);
            Thread.sleep(300);
            assertTrue(gotB.isEmpty(), "nothing is sent to a server that was removed");
            a.setPeers(Map.of(1, new InetSocketAddress("127.0.0.1", b.port())));
            TestCluster.await(() -> {
                a.send(1, ping);
                return !gotB.isEmpty();
            }, 5_000, "the message to arrive after the peer was added back");
        } finally {
            a.close();
            b.close();
        }
    }

    // ------------------------------------------------------------------ adding

    @Test
    void aNewServerIsCaughtUpThenVotesAndHoldsEverything() throws Exception {
        try (TestCluster cluster = cluster(4, 3); ReplicatedClient client = cluster.client(20_000)) {
            cluster.startAll();
            cluster.awaitLeader(5_000);
            for (int i = 0; i < 100; i++) {
                client.set("key" + i, "v" + i);
            }
            long t0 = System.nanoTime();
            assertTrue(addNew(cluster, client, 3));
            awaitVoters(client, Set.of(0, 1, 2, 3), 20_000);
            long millis = (System.nanoTime() - t0) / 1_000_000;
            TestCluster.await(cluster.servers[3]::isMember, 5_000, "the new server to know it votes");
            System.out.println("add a 4th server holding 100 entries: " + millis + " ms until it voted and the change was committed");
            Map<String, String> want = new HashMap<>();
            for (int i = 0; i < 100; i++) {
                want.put("key" + i, "v" + i);
            }
            TestCluster.await(() -> {
                try {
                    return want.equals(cluster.servers[3].localContents());
                } catch (InterruptedException e) {
                    return false;
                }
            }, 10_000, "the new server to hold all 100 entries");
            for (int i = 100; i < 120; i++) {
                client.set("key" + i, "v" + i);
            }
            assertEquals(Optional.of("v119"), client.get("key119"));
            assertFalse(client.addServer(3, cluster.members.get(3).host(), cluster.members.get(3).peerPort(),
                    cluster.members.get(3).clientPort()), "already a voter: nothing to do");
        }
    }

    @Test
    void aNewServerThatIsNeverAddedChangesNothing() throws Exception {
        try (TestCluster cluster = cluster(4, 3); ReplicatedClient client = cluster.client(20_000)) {
            cluster.startAll();
            int leader = cluster.awaitLeader(5_000);
            client.set("a", "1");
            long term = cluster.servers[leader].term();
            cluster.startJoiner(3);
            Thread.sleep(1_500);
            assertFalse(cluster.servers[3].isMember());
            assertEquals(Set.of(), cluster.servers[3].memberIds());
            assertEquals(leader, cluster.leader());
            assertEquals(term, cluster.servers[leader].term(), "a stranger must not disturb the group");
            assertEquals(Set.of(0, 1, 2), client.members().voters().keySet());
        }
    }

    @Test
    void aServerRestartedFromItsDiskKeepsTheMembershipAndWholeGroupRestartsToo() throws Exception {
        try (TestCluster cluster = cluster(4, 3); ReplicatedClient client = cluster.client(20_000)) {
            cluster.snapshotEvery = 15; // so a membership is also carried through a snapshot
            cluster.startAll();
            cluster.awaitLeader(5_000);
            for (int i = 0; i < 60; i++) {
                client.set("k" + i, "v" + i);
            }
            addNew(cluster, client, 3);
            awaitVoters(client, Set.of(0, 1, 2, 3), 20_000);
            for (int i = 60; i < 120; i++) {
                client.set("k" + i, "v" + i);
            }
            cluster.kill(3);
            cluster.start(3); // restarted as an ordinary member: it reads the group from its own disk
            TestCluster.await(cluster.servers[3]::isMember, 10_000, "the restarted server to know it votes");
            assertEquals(Set.of(0, 1, 2, 3), cluster.servers[3].memberIds());
            for (int i = 0; i < 4; i++) {
                cluster.kill(i);
            }
            for (int i = 0; i < 4; i++) {
                cluster.start(i);
            }
            cluster.awaitLeader(10_000);
            awaitVoters(client, Set.of(0, 1, 2, 3), 10_000);
            for (int i = 0; i < 120; i++) {
                assertEquals(Optional.of("v" + i), client.get("k" + i), "k" + i);
            }
        }
    }

    @Test
    void addingWorksWithAPeerSecret() throws Exception {
        byte[] secret = "peer-secret".getBytes();
        try (TestCluster cluster = new TestCluster(4, 3, secret, null, false, true)) {
            cluster.membership = true;
            try (ReplicatedClient client = cluster.client(20_000)) {
                cluster.startAll();
                cluster.awaitLeader(5_000);
                client.set("x", "1");
                addNew(cluster, client, 3);
                awaitVoters(client, Set.of(0, 1, 2, 3), 20_000);
                assertEquals(Optional.of("1"), client.get("x"));
            }
        }
    }

    // ------------------------------------------------------------------ removing

    @Test
    void aRemovedFollowerLearnsItAndTheRestCarryOn() throws Exception {
        try (TestCluster cluster = cluster(3, 3); ReplicatedClient client = cluster.client(20_000)) {
            cluster.startAll();
            int leader = cluster.awaitLeader(5_000);
            int gone = (leader + 1) % 3;
            client.set("a", "1");
            long t0 = System.nanoTime();
            assertTrue(client.removeServer(gone));
            Set<Integer> rest = new java.util.TreeSet<>(Set.of(0, 1, 2));
            rest.remove(gone);
            awaitVoters(client, rest, 10_000);
            System.out.println("remove a follower: " + (System.nanoTime() - t0) / 1_000_000 + " ms until the change was committed");
            TestCluster.await(() -> !cluster.servers[gone].isMember(), 10_000, "the removed server to learn it was removed");
            long termBefore = cluster.servers[leader].term();
            Thread.sleep(1_000);
            assertEquals(termBefore, cluster.servers[leader].term(), "a removed server must not start elections");
            cluster.kill(gone);
            for (int i = 0; i < 20; i++) {
                client.set("b" + i, "v");
            }
            assertEquals(Optional.of("1"), client.get("a"));
            assertFalse(client.removeServer(gone), "not a voter any more");
        }
    }

    @Test
    void aLeaderThatRemovesItselfHandsOverAndTheGroupGoesOn() throws Exception {
        try (TestCluster cluster = cluster(3, 3); ReplicatedClient client = cluster.client(20_000)) {
            cluster.startAll();
            int leader = cluster.awaitLeader(5_000);
            for (int i = 0; i < 30; i++) {
                client.set("k" + i, "v" + i);
            }
            long t0 = System.nanoTime();
            assertTrue(client.removeServer(leader));
            TestCluster.await(() -> cluster.leader() >= 0 && cluster.leader() != leader, 10_000, "another server to lead");
            long handover = (System.nanoTime() - t0) / 1_000_000;
            client.set("after", "x");
            long firstWrite = (System.nanoTime() - t0) / 1_000_000;
            System.out.println("the leader removed itself: another server led after " + handover + " ms, first write after "
                    + firstWrite + " ms");
            TestCluster.await(() -> !cluster.servers[leader].isMember(), 10_000, "the old leader to learn it was removed");
            assertFalse(cluster.servers[leader].isLeader());
            // The handover must have been the TimeoutNow the leader sends when its removal commits, not an ordinary election
            // timeout: without it the followers could not answer the leader, the removal did not commit, and the leader only
            // stopped through its own quorum check (measured: about 300 ms instead of a few).
            long timeoutNows = 0;
            for (int i = 0; i < 3; i++) {
                if (i != leader) {
                    ReplicatedServer s = cluster.servers[i];
                    timeoutNows += s.runtimeForMetrics().inspect(() -> s.runtimeForMetrics().raftNodeForServer().timeoutNowReceived());
                }
            }
            assertEquals(1, timeoutNows, "exactly one survivor should have been told to take over at once");
            Set<Integer> rest = new java.util.TreeSet<>(Set.of(0, 1, 2));
            rest.remove(leader);
            awaitVoters(client, rest, 10_000);
            for (int i = 0; i < 30; i++) {
                assertEquals(Optional.of("v" + i), client.get("k" + i));
            }
        }
    }

    // ------------------------------------------------------------------ refusals

    @Test
    void badRequestsAreRefusedAtOnceAndMembershipOffMeansNo() throws Exception {
        try (TestCluster cluster = cluster(4, 3); ReplicatedClient client = cluster.client(20_000)) {
            cluster.startAll();
            cluster.awaitLeader(5_000);
            ReplicatedClientException e = assertThrows(ReplicatedClientException.class,
                    () -> client.addServer(3, "", 0, 0));
            assertTrue(e.getMessage().contains("bad address"), e.getMessage());
            assertFalse(client.removeServer(42), "42 is not a voter");
            assertFalse(e.outcomeUnknown());
        }
        try (TestCluster cluster = new TestCluster(3); ReplicatedClient client = cluster.client(20_000)) {
            cluster.startAll();
            cluster.awaitLeader(5_000);
            long t0 = System.nanoTime();
            ReplicatedClientException e = assertThrows(ReplicatedClientException.class,
                    () -> client.addServer(5, "127.0.0.1", 9, 10));
            assertTrue(e.getMessage().contains("not enabled"), e.getMessage());
            assertTrue((System.nanoTime() - t0) / 1_000_000 < 3_000, "a refusal is an answer, not something to retry");
        }
    }

    @Test
    void theMembershipGaugesShowTheGroup() throws Exception {
        try (TestCluster cluster = cluster(4, 3); ReplicatedClient client = cluster.client(20_000)) {
            MetricsRegistry[] registries = new MetricsRegistry[4];
            for (int i = 0; i < 3; i++) {
                registries[i] = new MetricsRegistry();
                ReplicatedServer s = new ReplicatedServer(cluster.config(i)).enableMembership(false).enableMetrics(registries[i]);
                s.start();
                cluster.servers[i] = s;
            }
            cluster.awaitLeader(5_000);
            assertEquals(3.0, value(registries[0].render(), "districache_raft_members"));
            assertEquals(1.0, value(registries[0].render(), "districache_raft_is_member"));
            registries[3] = new MetricsRegistry();
            ReplicatedServer joiner = new ReplicatedServer(cluster.config(3)).enableMembership(true).enableMetrics(registries[3]);
            joiner.start();
            cluster.servers[3] = joiner;
            assertEquals(0.0, value(registries[3].render(), "districache_raft_is_member"));
            ReplicatedServer.Member m = cluster.members.get(3);
            assertTrue(client.addServer(3, m.host(), m.peerPort(), m.clientPort()));
            awaitVoters(client, Set.of(0, 1, 2, 3), 20_000);
            TestCluster.await(() -> value(registries[3].render(), "districache_raft_is_member") == 1.0
                    && value(registries[3].render(), "districache_raft_members") == 4.0, 5_000, "the joiner's gauges");
            assertTrue(value(registries[0].render(), "districache_raft_membership_changes") >= 1);
        }
    }

    // ------------------------------------------------------------------ under load

    @Test
    void serversComeAndGoUnderLoadWithoutLosingAnAcknowledgedWrite() throws Exception {
        try (TestCluster cluster = cluster(5, 3)) {
            cluster.startAll();
            cluster.awaitLeader(5_000);
            AtomicBoolean stop = new AtomicBoolean();
            AtomicInteger acknowledged = new AtomicInteger();
            AtomicInteger failed = new AtomicInteger();
            List<String> acked = new CopyOnWriteArrayList<>();
            Thread writer = new Thread(() -> {
                try (ReplicatedClient c = cluster.client(30_000)) {
                    int i = 0;
                    while (!stop.get()) {
                        String key = "w" + i++;
                        try {
                            c.set(key, "v");
                            acked.add(key);
                            acknowledged.incrementAndGet();
                        } catch (ReplicatedClientException e) {
                            failed.incrementAndGet();
                        }
                    }
                }
            }, "writer");
            writer.start();
            TestCluster.await(() -> acknowledged.get() >= 50, 20_000, "the writer to get going");
            List<String> steps = new ArrayList<>();
            try (ReplicatedClient admin = cluster.client(30_000)) {
                long t0 = System.nanoTime();
                addNew(cluster, admin, 3);
                awaitVoters(admin, Set.of(0, 1, 2, 3), 30_000);
                steps.add("add 3: " + (System.nanoTime() - t0) / 1_000_000 + " ms");
                t0 = System.nanoTime();
                addNew(cluster, admin, 4);
                awaitVoters(admin, Set.of(0, 1, 2, 3, 4), 30_000);
                steps.add("add 4: " + (System.nanoTime() - t0) / 1_000_000 + " ms");
                t0 = System.nanoTime();
                assertTrue(admin.removeServer(0));
                awaitVoters(admin, Set.of(1, 2, 3, 4), 30_000);
                steps.add("remove 0: " + (System.nanoTime() - t0) / 1_000_000 + " ms");
                int leader = cluster.awaitLeader(10_000);
                t0 = System.nanoTime();
                assertTrue(admin.removeServer(leader));
                Set<Integer> rest = new java.util.TreeSet<>(Set.of(1, 2, 3, 4));
                rest.remove(leader);
                awaitVoters(admin, rest, 30_000);
                steps.add("remove the leader (" + leader + "): " + (System.nanoTime() - t0) / 1_000_000 + " ms");
                int before = acknowledged.get();
                TestCluster.await(() -> acknowledged.get() >= before + 30, 30_000, "writes to continue");
            }
            stop.set(true);
            writer.join(40_000);
            System.out.println("membership changes under a writer: " + steps + "; writes acknowledged " + acknowledged.get()
                    + ", failed " + failed.get());
            assertEquals(0, failed.get(), "a membership change must not make the client give up");
            try (ReplicatedClient reader = cluster.client(30_000)) {
                for (String key : acked) {
                    assertEquals(Optional.of("v"), reader.get(key), key);
                }
            }
        }
    }
}
