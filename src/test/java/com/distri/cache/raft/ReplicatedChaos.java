package com.distri.cache.raft;

import com.distri.cache.linearizability.Operation;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.CompletableFuture;

/**
 * Runs clients against a simulated replicated cache while faults are injected, records what every client did and saw,
 * and checks the end state. Shared by the exactly-once tests and the linearizability tests.
 *
 * <p>Each of 4 clients has one request in flight at a time. If it gets no answer, or an answer that is not final
 * (NOT_LEADER, UNKNOWN), it retries the SAME request number, on the hinted leader or a random server.
 */
final class ReplicatedChaos {

    static final class Result {
        final List<Operation> history = new ArrayList<>();
        int acknowledged;
        int retries;
        int duplicatesInLog;
        long batches;
        long batchedEntries;
        long largestBatch;
        long snapshotsTaken;
        int transfers;
        long snapshotsInstalled;
        long snapshotChunksReceived;
    }

    private static final class Client {
        final int id;
        long seq;
        boolean active;
        int target;
        String op;
        String key;
        String value;
        long invokedAt;
        CompletableFuture<ReplicatedCache.Reply> inFlight;
        long sentAt;

        Client(int id) {
            this.id = id;
        }
    }

    private final ReplicatedHarness h;
    private final Random random;
    private final List<Client> clients = new ArrayList<>();
    private final List<long[]> acknowledged = new ArrayList<>();
    private final Result result = new Result();
    private boolean accepting = true;
    private Plan plan;
    private final Random membershipRandom;
    private final boolean readsSkipTheLog; // a read-index GET is not a log entry, so it is not "executed" anywhere

    private ReplicatedChaos(ReplicatedHarness h, long seed, boolean readsSkipTheLog) {
        this.h = h;
        this.readsSkipTheLog = readsSkipTheLog;
        this.random = new Random(seed * 31 + 5);
        this.membershipRandom = new Random(seed * 131 + 7);
        for (int c = 1; c <= 4; c++) {
            clients.add(new Client(c));
        }
    }

    /**
     * @param fault a deliberate bug to switch on in every server, or null
     * @param storageDir keep Raft state in files under this directory, or null for memory
     */
    static Result run(long seed, int steps, Chaos.Profile faults, RaftConfig config, ReplicatedCache.Fault fault,
            Path storageDir) {
        return run(seed, steps, faults, config, fault, storageDir, true);
    }

    /** @param endStateChecks false to return the history without the replica and exactly-once checks */
    static Result run(long seed, int steps, Chaos.Profile faults, RaftConfig config, ReplicatedCache.Fault fault,
            Path storageDir, boolean endStateChecks) {
        return run(seed, steps, faults, config, fault, storageDir, endStateChecks, false);
    }

    /** @param batching group commit on: clients' requests queue and are written together, as the real node does */
    static Result run(long seed, int steps, Chaos.Profile faults, RaftConfig config, ReplicatedCache.Fault fault,
            Path storageDir, boolean endStateChecks, boolean batching) {
        return run(seed, steps, faults, config, fault, storageDir, endStateChecks, batching,
                ReplicatedCache.ReadMode.LOG);
    }

    /** @param readMode LOG: every GET goes through the log; READ_INDEX: GETs use the heartbeat-confirmed read path */
    static Result run(long seed, int steps, Chaos.Profile faults, RaftConfig config, ReplicatedCache.Fault fault,
            Path storageDir, boolean endStateChecks, boolean batching, ReplicatedCache.ReadMode readMode) {
        return run(seed, steps, faults, config, fault, storageDir, endStateChecks, batching, readMode, -1);
    }

    /** @param snapshotDelaySteps zero or more: snapshots are prepared by a simulated background worker (see SimCluster) */
    static Result run(long seed, int steps, Chaos.Profile faults, RaftConfig config, ReplicatedCache.Fault fault,
            Path storageDir, boolean endStateChecks, boolean batching, ReplicatedCache.ReadMode readMode,
            int snapshotDelaySteps) {
        return run(seed, steps, faults, config, fault, storageDir, endStateChecks, batching, readMode, snapshotDelaySteps, 0);
    }

    /** Membership changes during the run: {@code capacity} server slots, the first {@code initial} of them the first members. */
    record Plan(int capacity, int initial, double changeRate) {}

    /** @param transferRate chance per tick that the leader is asked to hand over leadership (0: never) */
    static Result run(long seed, int steps, Chaos.Profile faults, RaftConfig config, ReplicatedCache.Fault fault,
            Path storageDir, boolean endStateChecks, boolean batching, ReplicatedCache.ReadMode readMode,
            int snapshotDelaySteps, double transferRate) {
        return run(seed, steps, faults, config, fault, storageDir, endStateChecks, batching, readMode, snapshotDelaySteps,
                transferRate, null);
    }

    /** @param plan servers are added to and removed from the group during the run (null: a fixed group) */
    static Result run(long seed, int steps, Chaos.Profile faults, RaftConfig config, ReplicatedCache.Fault fault,
            Path storageDir, boolean endStateChecks, boolean batching, ReplicatedCache.ReadMode readMode,
            int snapshotDelaySteps, double transferRate, Plan plan) {
        int n = plan != null ? plan.capacity() : seed % 2 == 0 ? 3 : 5;
        int initial = plan != null ? plan.initial() : n;
        ReplicatedHarness h = new ReplicatedHarness(n, initial, seed, config, storageDir, batching, readMode, snapshotDelaySteps);
        if (fault != null) {
            h.faultForAllNodes = fault;
            for (ReplicatedCache c : h.caches) {
                c.injectFault(fault);
            }
        }
        ReplicatedChaos run = new ReplicatedChaos(h, seed, readMode == ReplicatedCache.ReadMode.READ_INDEX);
        run.plan = plan;
        Chaos chaos = new Chaos(h.cluster, seed);
        chaos.beforeStep = () -> {
            run.tick();
            run.changeMembership();
        };
        chaos.transferRate = transferRate;
        Chaos.Profile noRandomProposals = new Chaos.Profile(0, faults.crashRate(), faults.restartRate(),
                faults.partitionRate(), faults.healRate(), faults.networkChangeRate());
        chaos.run(steps, noRandomProposals);
        run.settle();
        h.collectLive();
        run.result.batches = h.batches;
        run.result.batchedEntries = h.batchedEntries;
        run.result.largestBatch = h.largestBatch;
        run.result.transfers = h.cluster.transfersStarted;
        run.result.snapshotsTaken = h.snapshotsTaken;
        run.result.snapshotsInstalled = h.snapshotsInstalled;
        run.result.snapshotChunksReceived = h.snapshotChunksReceived;
        if (endStateChecks) {
            run.check();
        }
        return run.result;
    }

    /** With the plan's probability, asks the current leader to remove a server or to add one (starting it first if it never ran). */
    private void changeMembership() {
        if (plan == null || membershipRandom.nextDouble() >= plan.changeRate()) {
            return;
        }
        int leader = h.cluster.leader();
        if (leader < 0) {
            return;
        }
        java.util.List<Integer> members = new ArrayList<>(h.cluster.node(leader).members().keySet());
        if (members.size() > 2 && membershipRandom.nextBoolean()) {
            h.cluster.removeServer(leader, members.get(membershipRandom.nextInt(members.size())));
            return;
        }
        java.util.List<Integer> others = new ArrayList<>();
        for (int i = 0; i < plan.capacity(); i++) {
            if (!members.contains(i)) {
                others.add(i);
            }
        }
        if (others.isEmpty()) {
            return;
        }
        int slot = others.get(membershipRandom.nextInt(others.size()));
        if (!h.cluster.exists(slot)) {
            h.cluster.startJoiner(slot);
        }
        h.cluster.addServer(leader, slot);
    }

    private void tick() {
        for (Client c : clients) {
            drive(c);
        }
        h.pollAll();
    }

    private void settle() {
        accepting = false;
        for (int i = 0; i < h.caches.length; i++) {
            h.cluster.restart(i);
        }
        h.cluster.heal();
        h.cluster.dropRate = 0;
        h.cluster.duplicateRate = 0;
        h.cluster.minDelay = 1;
        h.cluster.maxDelay = 3;
        boolean settled = h.until(() -> {
            for (Client c : clients) {
                drive(c);
            }
            for (Client c : clients) {
                if (c.active) {
                    return false;
                }
            }
            return h.fullyApplied();
        }, 8_000);
        if (!settled) {
            throw h.cluster.violation("clients or servers did not settle after the faults ended; servers:" + h.cluster.describeNodes());
        }
    }

    /** Replicas identical; no request executed twice anywhere; every acknowledged request executed everywhere. */
    private void check() {
        h.cluster.deepCheck();
        // the voters at the end (all servers, in a fixed group): a server that was removed stopped being kept up to date
        java.util.List<Integer> voters = new ArrayList<>(h.cluster.node(h.cluster.leader()).members().keySet());
        int first = voters.get(0);
        Map<String, String> reference = h.caches[first].contents();
        for (int i : voters) {
            if (!reference.equals(h.caches[i].contents())) {
                throw h.cluster.violation("node " + i + " holds different data than node " + first);
            }
        }
        int executed = 0;
        for (Client c : clients) {
            for (long s = 1; s <= c.seq; s++) {
                for (int i : voters) {
                    int times = h.caches[i].executions(c.id, s);
                    if (times > 1) {
                        throw h.cluster.violation("request " + c.id + ":" + s + " was executed " + times
                                + " times on node " + i);
                    }
                }
                executed += h.caches[first].executions(c.id, s);
            }
        }
        for (long[] ack : acknowledged) {
            for (int i : voters) {
                if (h.caches[i].executions(ack[0], ack[1]) != 1) {
                    throw h.cluster.violation("acknowledged request " + ack[0] + ":" + ack[1]
                            + " was not executed on node " + i);
                }
            }
        }
        result.duplicatesInLog = Math.max(0, h.cluster.applied(first).size() - executed);
        result.acknowledged = acknowledged.size();
    }

    private void drive(Client c) {
        int n = h.caches.length;
        if (!c.active) {
            if (!accepting || random.nextDouble() > 0.25) {
                return;
            }
            c.seq++;
            c.active = true;
            c.target = random.nextInt(n);
            c.inFlight = null;
            c.key = "k" + random.nextInt(5);
            c.value = "c" + c.id + "-" + c.seq;
            int pick = random.nextInt(10);
            c.op = pick < 5 ? "set" : pick < 8 ? "get" : "del";
            c.invokedAt = h.cluster.now;
        }
        if (c.inFlight == null) {
            if (h.caches[c.target] == null) {
                c.target = random.nextInt(n);
                return;
            }
            ReplicatedCache cache = h.caches[c.target];
            c.inFlight = switch (c.op) {
                case "set" -> cache.set(c.id, c.seq, c.key, c.value, -1);
                case "get" -> cache.get(c.id, c.seq, c.key);
                default -> cache.delete(c.id, c.seq, c.key);
            };
            c.sentAt = h.cluster.now;
            return;
        }
        if (c.inFlight.isDone()) {
            ReplicatedCache.Reply reply = c.inFlight.join();
            c.inFlight = null;
            switch (reply.kind()) {
                case OK -> {
                    long now = h.cluster.now;
                    result.history.add(switch (c.op) {
                        case "set" -> Operation.set(c.id, c.key, c.value, c.invokedAt, now);
                        case "get" -> Operation.get(c.id, c.key, reply.found(), reply.value(), c.invokedAt, now);
                        default -> Operation.delete(c.id, c.key, reply.found(), c.invokedAt, now);
                    });
                    if (!(readsSkipTheLog && c.op.equals("get"))) {
                        acknowledged.add(new long[] {c.id, c.seq});
                    }
                    c.active = false;
                }
                case NOT_LEADER -> {
                    c.target = reply.leaderHint() >= 0 ? reply.leaderHint() : random.nextInt(n);
                    result.retries++;
                }
                case UNKNOWN -> {
                    c.target = random.nextInt(n);
                    result.retries++;
                }
                case STALE -> throw h.cluster.violation("client " + c.id + " got STALE for its current request");
                default -> throw new IllegalStateException();
            }
        } else if (h.cluster.now - c.sentAt > 80) {
            c.inFlight = null; // no answer: give up on this server and retry the same request number elsewhere
            c.target = random.nextInt(n);
            result.retries++;
        }
    }
}
