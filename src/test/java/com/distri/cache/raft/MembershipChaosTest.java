package com.distri.cache.raft;

import static org.junit.jupiter.api.Assertions.*;

import com.distri.cache.linearizability.LinearizabilityChecker;
import com.distri.cache.linearizability.LinearizabilityChecker.Status;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Random;
import org.junit.jupiter.api.Test;

/**
 * Servers are added and removed while the simulated network drops, duplicates, delays and splits messages and servers crash
 * and restart. Every Raft invariant is checked after every call, then the group must recover and the client histories must
 * be linearizable.
 */
class MembershipChaosTest {

    private static RaftConfig cfg(long seed) {
        RaftConfig c = RaftConfig.defaults().withMembership(true).withPreVote(seed % 2 == 0);
        return seed % 3 == 0 ? c.withSnapshotEvery(8) : c;
    }

    /** Slots 0 to capacity-1; odd seeds start with 5 members, even seeds with 3. */
    private static SimCluster newCluster(long seed) {
        int initial = seed % 2 == 0 ? 3 : 5;
        int capacity = seed % 2 == 0 ? 6 : 7;
        return new SimCluster(capacity, initial, seed, cfg(seed), null, seed % 4 == 0 ? 3 : -1);
    }

    @Test
    void safetyAndRecoveryHoldWhileServersComeAndGo() {
        int started = 0;
        int finished = 0;
        for (long seed = 1; seed <= 60; seed++) {
            SimCluster cluster = newCluster(seed);
            Chaos chaos = new Chaos(cluster, seed);
            Random random = new Random(seed * 977 + 3);
            chaos.beforeStep = () -> changeSomeone(cluster, random, 0.01);
            chaos.run(3_000, seed % 3 == 0 ? Chaos.Profile.brutal() : Chaos.Profile.normal());
            chaos.settleAndCheck(6_000);
            started += cluster.membershipChangesStarted;
            int leader = cluster.leader();
            assertTrue(cluster.node(leader).isMember(), "seed " + seed + ": the leader must be a voter");
            finished += cluster.node(leader).membershipChanges() > 0 ? 1 : 0;
        }
        System.out.println("membership chaos: " + started + " changes accepted over 60 runs, " + finished + " runs ended with a changed group");
        assertTrue(started >= 300, "too few membership changes actually started: " + started);
    }

    /** With probability {@code rate}, the leader removes a random server or adds one (starting it first if it never ran). */
    static void changeSomeone(SimCluster cluster, Random random, double rate) {
        if (random.nextDouble() >= rate) {
            return;
        }
        int leader = cluster.leader();
        if (leader < 0) {
            return;
        }
        List<Integer> members = new ArrayList<>(cluster.node(leader).members().keySet());
        if (members.size() > 2 && random.nextBoolean()) {
            cluster.removeServer(leader, members.get(random.nextInt(members.size())));
            return;
        }
        List<Integer> others = new ArrayList<>();
        for (int i = 0; i < cluster.n; i++) {
            if (!members.contains(i)) {
                others.add(i);
            }
        }
        if (others.isEmpty()) {
            return;
        }
        int slot = others.get(random.nextInt(others.size()));
        if (!cluster.exists(slot)) {
            cluster.startJoiner(slot);
        }
        cluster.addServer(leader, slot);
    }

    @Test
    void clientHistoriesStayLinearizableWhileServersComeAndGo() {
        LinearizabilityChecker checker = new LinearizabilityChecker();
        int ops = 0;
        for (long seed = 1; seed <= 40; seed++) {
            for (Chaos.Profile profile : new Chaos.Profile[] {Chaos.Profile.normal(), Chaos.Profile.brutal()}) {
                ReplicatedCache.ReadMode mode = seed % 2 == 0 ? ReplicatedCache.ReadMode.READ_INDEX : ReplicatedCache.ReadMode.LOG;
                int capacity = seed % 2 == 0 ? 6 : 7;
                int initial = seed % 2 == 0 ? 3 : 5;
                ReplicatedChaos.Result r = ReplicatedChaos.run(seed, 3_000, profile, cfg(seed), null, null, true,
                        seed % 4 < 2, mode, -1, 0.003, new ReplicatedChaos.Plan(capacity, initial, 0.01));
                LinearizabilityChecker.Result res = checker.check(r.history);
                assertEquals(Status.LINEARIZABLE, res.status(), "seed " + seed + "\n" + res.explanation());
                ops += r.history.size();
            }
        }
        System.out.println("membership linearizability: " + ops + " recorded operations checked, all linearizable");
        assertTrue(ops > 8_000, "too little checked: " + ops);
    }

    @Test
    void serversThatRestartFromFilesWithTornTailsKeepTheMembership() throws IOException {
        int acknowledged = 0;
        for (long seed = 801; seed <= 830; seed++) {
            Path dir = Files.createTempDirectory("raft-membership-chaos");
            try {
                ReplicatedChaos.Result r = ReplicatedChaos.run(seed, 2_500, Chaos.Profile.brutal(),
                        RaftConfig.defaults().withMembership(true).withSnapshotEvery(6).withPreVote(seed % 2 == 0), null, dir,
                        true, true, ReplicatedCache.ReadMode.LOG, -1, 0, new ReplicatedChaos.Plan(6, 3, 0.012));
                acknowledged += r.acknowledged;
            } finally {
                try (var walk = Files.walk(dir)) {
                    walk.sorted(Comparator.reverseOrder()).forEach(p -> p.toFile().delete());
                }
            }
        }
        assertTrue(acknowledged > 100, "got " + acknowledged);
    }
}
