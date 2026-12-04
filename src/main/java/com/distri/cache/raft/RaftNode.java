package com.distri.cache.raft;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;

/**
 * One server of a Raft group: leader election, log replication and commit, as in "In Search of an Understandable
 * Consensus Algorithm" (Ongaro and Ousterhout), including log compaction by snapshots (section 7) but without
 * membership changes.
 *
 * <p>The node is a plain state machine. It owns no threads, sockets or clocks: the caller supplies time as calls to
 * {@link #tick()} and incoming messages as calls to {@link #receive}, and gets outgoing messages through the
 * {@link Transport}. That makes it deterministic, which is what lets a simulator replay a failure exactly from a
 * random seed. <b>It is not thread-safe</b>; the caller must serialise all calls.
 *
 * <p>Durability: the term, the vote and the log live in the {@link RaftStorage}. They are written before any message
 * that depends on them is sent, so a node that crashes and is rebuilt on the same storage keeps its promises.
 * Everything else (role, commit index, what has been applied, leader state) is rebuilt after a restart.
 *
 * <p>Also included: a new leader appends a no-op entry so that entries of earlier terms become committed; a leader
 * that cannot hear from a majority for an election timeout steps down (check-quorum); pre-vote (opt-in);
 * leadership transfer ({@link #transferLeadership}). Not included: membership changes.
 * A snapshot travels in chunks (one in flight per follower, acknowledged one by one), so a large snapshot never
 * blocks the heartbeats queued behind it.
 *
 * <p>Read-index reads (Raft thesis section 6.4): {@link #beginRead} answers a read without writing to the log. The
 * leader notes its commit index (at least the index of its own first entry of the term), confirms with a round of
 * heartbeats that a majority still follows it, waits until it has applied up to the noted index, and only then calls
 * {@link ReadListener#ready}. No clocks or leases are involved.
 */
public final class RaftNode {

    public enum Role { FOLLOWER, CANDIDATE, LEADER }

    /** Result of {@link #propose}: either the position the entry was given, or who to ask instead. */
    public record ProposeResult(boolean accepted, long index, long term, int leaderHint) {}

    /** Result of {@link #beginRead}: accepted, or who to ask instead. */
    public record ReadStart(boolean accepted, int leaderHint) {}

    /** Told, on the node's own thread, when a read-index read may be answered or must be abandoned. */
    public interface ReadListener {
        /** Leadership was confirmed and everything the read must see is applied: answer from the state machine now. */
        void ready(Object token);

        /** Leadership was lost before the read could be confirmed; it was not answered and may be retried elsewhere. */
        void failed(Object token);
    }

    private record PendingRead(Object token, long round, long index) {}

    private final int id;
    /** The other voting servers of the membership in force (the latest in the log, committed or not). Changes only with {@link #refreshConfig}. */
    private List<Integer> peers;
    private int majority;
    private final RaftStorage storage;
    private final Transport transport;
    private final StateMachine stateMachine;
    private final RaftConfig config;
    private final Random random;

    private Role role = Role.FOLLOWER;
    private long currentTerm;
    private int votedFor;
    private int leaderId = -1;
    private long commitIndex;
    private long lastApplied;

    private int electionElapsed;
    private int electionTimeout;
    private int heartbeatElapsed;

    private final Set<Integer> votesGranted = new HashSet<>();

    /** Pre-vote: true while this node is asking whether a majority would vote for it; its term has NOT been raised. */
    private boolean preCandidate;
    private final Set<Integer> preVotesGranted = new HashSet<>();
    private long preVoteRoundsStarted;
    private long preVotesDenied;

    // leader state
    private final Map<Integer, Long> nextIndex = new HashMap<>();
    private final Map<Integer, Long> matchIndex = new HashMap<>();
    private final Set<Integer> heardFrom = new HashSet<>();
    private int quorumElapsed;
    private long ticks;
    /** The snapshot this leader is sending to a follower, and how far the follower has got. */
    private static final class SnapshotSend {
        final long index;
        final long term;
        final byte[] state;
        long offset;            // start of the next chunk to send: everything before it is acknowledged
        long followerOffset;    // what the follower's latest reply says it holds
        long sentAt = -1;       // tick of the last chunk sent, -1 for none

        SnapshotSend(RaftStorage.Snapshot snapshot) {
            this.index = snapshot.index();
            this.term = snapshot.term();
            this.state = snapshot.state();
        }
    }

    /** A snapshot this follower is assembling from chunks. Identified by who sends it and which snapshot it is. */
    private static final class IncomingSnapshot {
        final long term;
        final int leader;
        final long index;
        final long lastTerm;
        byte[] buffer = new byte[0];
        int received;

        IncomingSnapshot(long term, int leader, long index, long lastTerm) {
            this.term = term;
            this.leader = leader;
            this.index = index;
            this.lastTerm = lastTerm;
        }

        void append(byte[] data) {
            if (received + data.length > buffer.length) {
                long wanted = Math.max((long) received + data.length, Math.min(2L * buffer.length, RaftStorage.MAX_SNAPSHOT_BYTES));
                buffer = java.util.Arrays.copyOf(buffer, (int) wanted);
            }
            System.arraycopy(data, 0, buffer, received, data.length);
            received += data.length;
        }
    }

    private final Map<Integer, SnapshotSend> snapshotSends = new HashMap<>();
    /** What this node accepts as one snapshot. A field only so a test can lower it; production code never changes it. */
    int maxSnapshotBytes = RaftStorage.MAX_SNAPSHOT_BYTES;

    /** How many snapshots this leader is holding for transfers still in progress (each keeps its bytes in memory). */
    int snapshotTransfersInProgress() {
        return snapshotSends.size();
    }
    private IncomingSnapshot incoming;
    private long snapshotChunksSent;
    private long snapshotChunksReceived;
    private long snapshotsTaken;
    private SnapshotWorker snapshotWorker;      // null: snapshots are taken on the node's thread
    private boolean snapshotInFlight;
    private long snapshotsInstalled;
    private long snapshotsSkipped;
    /** Leadership transfer in progress: the follower this leader is handing over to, or -1. */
    private int transferTarget = -1;
    private long transferStartedAt;
    private boolean timeoutNowSent;
    private long transfersStarted;
    private long timeoutNowReceived;
    // ---- membership (see addServer / removeServer); all of it is inert unless config.membership()
    private final boolean membershipEnabled;
    private Membership.Config baseConfig;                                       // membership as of the snapshot (or the bootstrap list)
    private final TreeMap<Long, Membership.Config> configLog = new TreeMap<>();  // membership entries in the log after the snapshot
    private Membership.Config active;                                           // the latest of those, else baseConfig
    private final Map<Integer, Learner> learners = new HashMap<>();             // leader only: servers being caught up before they vote
    private final Map<Integer, Removed> removedPending = new HashMap<>();       // leader only: removed servers still being told so
    private MembershipListener membershipListener;
    private long membershipChanges;
    private ReadListener readListener;
    private long readRound;                              // number of the latest read started by this leader
    private long termStartIndex;                         // index of this leader's first entry (its no-op)
    private final Map<Integer, Long> ackedRound = new HashMap<>();
    private final List<PendingRead> pendingReads = new ArrayList<>();
    private long readsServed;

    /**
     * @param peers the ids of the OTHER servers in the group (the group has {@code peers.size() + 1} servers)
     * @param random the source of election-timeout randomness (seed it to make runs repeatable)
     */
    public RaftNode(int id, List<Integer> peers, RaftStorage storage, Transport transport, StateMachine stateMachine,
            RaftConfig config, Random random) {
        this(id, bootstrapConfig(id, peers), storage, transport, stateMachine, config, random);
    }

    private static Membership.Config bootstrapConfig(int id, List<Integer> peers) {
        if (peers.contains(id)) {
            throw new IllegalArgumentException("peers must not contain this node's own id");
        }
        Map<Integer, String> members = new HashMap<>();
        members.put(id, "");
        for (int peer : peers) {
            members.put(peer, "");
        }
        return new Membership.Config(members);
    }

    /**
     * @param initial the voting servers when this node first starts, itself included. An empty configuration starts the node
     *     as a <b>joiner</b>: it votes for nobody and never campaigns until a leader replicates to it a membership that
     *     includes it (see {@link #addServer}). After a restart the membership in the snapshot and the log wins over this.
     */
    public RaftNode(int id, Membership.Config initial, RaftStorage storage, Transport transport,
            StateMachine stateMachine, RaftConfig config, Random random) {
        this.id = id;
        this.membershipEnabled = config.membership();
        this.baseConfig = initial;
        this.storage = storage;
        this.transport = transport;
        this.stateMachine = stateMachine;
        this.config = config;
        this.random = random;
        this.currentTerm = storage.currentTerm();
        this.votedFor = storage.votedFor();
        RaftStorage.Snapshot snapshot = storage.snapshot();
        if (snapshot != null) {
            byte[] state = snapshot.state();
            Membership.Unwrapped wrapped = Membership.unwrapSnapshot(state);
            if (wrapped != null) {
                baseConfig = wrapped.config();
                state = wrapped.state();
            }
            stateMachine.restore(state); // the log before this point is gone; the snapshot is the state
            commitIndex = snapshot.index();
            lastApplied = snapshot.index();
        }
        rebuildConfigFromLog();
        resetElectionTimer();
    }

    /** What a background snapshot produced: a prepared snapshot, or "too large", or the failure. */
    public record SnapshotOutcome(RaftStorage.PreparedSnapshot prepared, boolean tooLarge, Throwable failure) {}

    /**
     * Where the slow part of a snapshot (encoding the state, writing and forcing the file) runs, so that the node's thread
     * keeps sending heartbeats and serving requests meanwhile.
     */
    public interface SnapshotWorker {
        /**
         * Runs {@code work} on some other thread (or later), and then calls {@code done} with its result ON THE NODE'S
         * THREAD. {@code work} touches only the frozen copy of the state and its own temporary file, never the node.
         */
        void submit(java.util.function.Supplier<SnapshotOutcome> work, java.util.function.Consumer<SnapshotOutcome> done);
    }

    /**
     * Takes snapshots through {@code worker} instead of on the node's thread. Call before the node is used. Without it (the
     * default, and what the deterministic simulator uses unless it says otherwise) a snapshot is encoded and written on the
     * node's thread.
     */
    public void setSnapshotWorker(SnapshotWorker worker) {
        this.snapshotWorker = worker;
    }

    /** True while a snapshot is being prepared in the background. */
    public boolean snapshotInFlight() {
        return snapshotInFlight;
    }

    // ------------------------------------------------------------------ observers

    public int id() {
        return id;
    }

    public Role role() {
        return role;
    }

    public long term() {
        return currentTerm;
    }

    /** The server this node believes is the current leader, or -1. */
    public int leaderId() {
        return leaderId;
    }

    public long commitIndex() {
        return commitIndex;
    }

    public long lastApplied() {
        return lastApplied;
    }

    public long lastLogIndex() {
        return storage.lastIndex();
    }

    /** Index of the last log entry covered by this node's snapshot, 0 if it has none. */
    public long snapshotIndex() {
        return storage.snapshotIndex();
    }

    /** Snapshots this node took itself since it started. */
    public long snapshotsTaken() {
        return snapshotsTaken;
    }

    /** Snapshots this node received from a leader and installed since it started. */
    public long snapshotsInstalled() {
        return snapshotsInstalled;
    }

    /** Read-index reads that were answered since this node started. */
    public long readsServed() {
        return readsServed;
    }

    /** Read-index reads waiting for confirmation or for the state machine to catch up. */
    public int pendingReads() {
        return pendingReads.size();
    }

    /** Snapshot chunks this node (as leader) has sent, retransmissions included. */
    public long snapshotChunksSent() {
        return snapshotChunksSent;
    }

    /** Snapshot chunks this node (as follower) has accepted as the next piece of a snapshot. */
    public long snapshotChunksReceived() {
        return snapshotChunksReceived;
    }

    /** True while this node is asking whether a majority would vote for it (pre-vote); its term has not been raised. */
    public boolean isPreCandidate() {
        return preCandidate;
    }

    /** How many pre-vote rounds this node has started. */
    public long preVoteRoundsStarted() {
        return preVoteRoundsStarted;
    }

    /** How many pre-votes this node has refused. */
    public long preVotesDenied() {
        return preVotesDenied;
    }

    /** Leadership transfers this node started as leader. */
    public long transfersStarted() {
        return transfersStarted;
    }

    /** The server this leader is handing leadership to, or -1 when no transfer is in progress. */
    public int transferTarget() {
        return transferTarget;
    }

    /** Times this node obeyed a TimeoutNow (started an election because its leader asked). */
    public long timeoutNowReceived() {
        return timeoutNowReceived;
    }

    /** Times a snapshot was due but the state was too large to snapshot. */
    public long snapshotsSkipped() {
        return snapshotsSkipped;
    }

    // ------------------------------------------------------------------ inputs

    /** One unit of time has passed. */
    public void tick() {
        ticks++;
        if (!lingering.isEmpty() && lingering.values().removeIf(r -> ticks > r.until())) {
            notifyPeers();
        }
        if (role == Role.LEADER) {
            heartbeatElapsed++;
            if (heartbeatElapsed >= config.heartbeatTicks()) {
                heartbeatElapsed = 0;
                broadcastAppend();
            }
            if (transferTarget != -1 && ticks - transferStartedAt >= config.electionTimeoutMaxTicks()) {
                transferTarget = -1; // the target did not take over in an election timeout: carry on as leader
            }
            if (membershipEnabled) {
                housekeepMembership();
            }
            if (config.checkQuorum()) {
                quorumElapsed++;
                if (quorumElapsed >= config.electionTimeoutMinTicks()) {
                    int heard = 0;
                    for (int peer : peers) {
                        if (heardFrom.contains(peer)) {
                            heard++;
                        }
                    }
                    boolean hearsMajority = heard + selfVote() >= majority;
                    heardFrom.clear();
                    quorumElapsed = 0;
                    if (!hearsMajority) {
                        becomeFollower(currentTerm, -1);
                    }
                }
            }
        } else {
            electionElapsed++;
            if (electionElapsed >= electionTimeout) {
                if (membershipEnabled && !active.contains(id)) {
                    resetElectionTimer(); // not a voter (a joiner, or removed): never campaigns
                } else {
                    electionTimeoutFired();
                }
            }
        }
    }

    /**
     * Asks to add {@code command} to the replicated log. Only a leader accepts. Acceptance means the entry is in
     * the leader's log, <b>not</b> that it is committed; it commits when a majority has it (see
     * {@link #commitIndex()}), and it can still be lost if this leader loses leadership first.
     */
    public ProposeResult propose(byte[] command) {
        return proposeBatch(List.of(command));
    }

    /**
     * Group commit: adds several commands to the log with <b>one</b> storage write (one fsync), one broadcast and one
     * commit check. The entries get consecutive indexes starting at {@link ProposeResult#index()}, the same safety
     * rules as {@link #propose} apply to each of them: they are durable on this node before any follower is told
     * about them, and none counts as committed until a majority holds it.
     *
     * @return {@code index} is the index of the FIRST command; the command at position {@code i} has index
     *     {@code index + i}. Not accepted (and nothing written) if this node is not the leader.
     */
    public ProposeResult proposeBatch(List<byte[]> commands) {
        if (commands.isEmpty()) {
            throw new IllegalArgumentException("a batch cannot be empty");
        }
        for (byte[] command : commands) {
            if (command.length == 0) {
                throw new IllegalArgumentException("a command cannot be empty (empty is reserved for no-op entries)");
            }
            if (membershipEnabled && Membership.isEntry(command)) {
                throw new IllegalArgumentException("a command cannot start with the byte reserved for membership entries");
            }
        }
        if (role != Role.LEADER) {
            return new ProposeResult(false, 0, currentTerm, leaderId);
        }
        if (transferTarget != -1 && !config.faults().contains(RaftConfig.Fault.TRANSFER_KEEP_ACCEPTING)) {
            // Handing over: no new entries, or the target's log would keep falling behind. No leader to point to yet.
            return new ProposeResult(false, 0, currentTerm, -1);
        }
        List<LogEntry> entries = new ArrayList<>(commands.size());
        for (byte[] command : commands) {
            entries.add(new LogEntry(currentTerm, command));
        }
        long first = storage.lastIndex() + 1;
        storage.append(entries);
        broadcastAppend();
        advanceCommit(); // a group of one commits at once
        return new ProposeResult(true, first, currentTerm, id);
    }

    public void setReadListener(ReadListener listener) {
        this.readListener = listener;
    }

    /**
     * Starts a linearizable read that does not use the log. Only a leader accepts. {@code token} is handed back to the
     * {@link ReadListener}, possibly before this method returns (a one-server group has nothing to confirm).
     * The read is answered once (1) the leader's first entry of this term is committed, so its commit index is known
     * to be current, (2) a majority has acknowledged a heartbeat sent after this call, so no newer leader exists, and
     * (3) the state machine has applied everything up to the commit index noted now.
     */
    public ReadStart beginRead(Object token) {
        if (role != Role.LEADER) {
            return new ReadStart(false, leaderId);
        }
        if (readListener == null) {
            throw new IllegalStateException("no ReadListener set");
        }
        readRound++;
        long index = config.faults().contains(RaftConfig.Fault.READ_IGNORE_TERM_START)
                ? commitIndex : Math.max(commitIndex, termStartIndex);
        pendingReads.add(new PendingRead(token, readRound, index));
        broadcastAppend(); // stamped with the new round: the replies prove this leader was still followed after now
        serveReads();
        return new ReadStart(true, id);
    }

    /** Answers every pending read that is confirmed and caught up. Leader only. */
    private void serveReads() {
        if (role != Role.LEADER || pendingReads.isEmpty()) {
            return;
        }
        List<PendingRead> ready = new ArrayList<>();
        for (PendingRead read : pendingReads) {
            if (lastApplied < read.index()) {
                continue;
            }
            boolean confirmed;
            if (config.faults().contains(RaftConfig.Fault.READ_SKIP_LEADERSHIP_CHECK)) {
                confirmed = true;
            } else {
                int acks = selfVote();
                for (int peer : peers) {
                    long acked = ackedRound.getOrDefault(peer, -1L);
                    boolean counts = config.faults().contains(RaftConfig.Fault.READ_COUNT_OLD_ACKS)
                            ? acked >= 0 : acked >= read.round();
                    if (counts) {
                        acks++;
                    }
                }
                confirmed = acks >= majority;
            }
            if (confirmed) {
                ready.add(read);
            }
        }
        pendingReads.removeAll(ready);
        for (PendingRead read : ready) {
            readsServed++;
            readListener.ready(read.token());
        }
    }

    private void failPendingReads() {
        if (pendingReads.isEmpty()) {
            return;
        }
        List<PendingRead> failed = new ArrayList<>(pendingReads);
        pendingReads.clear();
        for (PendingRead read : failed) {
            readListener.failed(read.token());
        }
    }

    /** A message from server {@code from} arrived. */
    public void receive(int from, RaftMessage message) {
        if (membershipEnabled && !config.faults().contains(RaftConfig.Fault.MEMBERSHIP_NO_NONMEMBER_FILTER)
                && !active.contains(from) && leaderIsAlive()) {
            // While this node hears from a leader, a server that is not in the membership it knows (one that was removed,
            // say, and never learnt it) must not be able to raise its term or win its vote. Without a live leader the
            // request is judged normally: this node's own membership may be a stale or uncommitted view, and refusing
            // everyone it does not list can leave the group with no server able to win (found by the disk chaos test).
            if (message instanceof RaftMessage.RequestVote) {
                transport.send(from, new RaftMessage.RequestVoteReply(currentTerm, false));
                return;
            }
            if (message instanceof RaftMessage.PreVote) {
                preVotesDenied++;
                transport.send(from, new RaftMessage.PreVoteReply(currentTerm, false));
                return;
            }
        }
        // A pre-vote carries a term nobody has entered yet, and so does a granted reply to one: neither may move this
        // node's term. (A refused reply carries the sender's real term, which is adopted like any other.)
        boolean termIsOnlyAProposal = (message instanceof RaftMessage.PreVote
                        && !config.faults().contains(RaftConfig.Fault.PREVOTE_ADOPT_TERM))
                || (message instanceof RaftMessage.PreVoteReply r && r.granted());
        if (message.term() > currentTerm && !termIsOnlyAProposal) {
            // Someone is in a newer term: whatever this node was, it is now a follower in that term.
            becomeFollower(message.term(), -1);
        }
        if (message instanceof RaftMessage.RequestVote m) {
            onRequestVote(from, m);
        } else if (message instanceof RaftMessage.RequestVoteReply m) {
            onRequestVoteReply(from, m);
        } else if (message instanceof RaftMessage.PreVote m) {
            onPreVote(from, m);
        } else if (message instanceof RaftMessage.PreVoteReply m) {
            onPreVoteReply(from, m);
        } else if (message instanceof RaftMessage.AppendEntries m) {
            onAppendEntries(from, m);
        } else if (message instanceof RaftMessage.AppendEntriesReply m) {
            onAppendEntriesReply(from, m);
        } else if (message instanceof RaftMessage.InstallSnapshot m) {
            onInstallSnapshot(from, m);
        } else if (message instanceof RaftMessage.SnapshotChunkReply m) {
            onSnapshotChunkReply(from, m);
        } else if (message instanceof RaftMessage.TimeoutNow m) {
            onTimeoutNow(from, m);
        }
    }

    // ------------------------------------------------------------------ membership

    /** What {@link #addServer} and {@link #removeServer} did. */
    public enum ChangeResult {
        /** The change was accepted (for an add: the server is now being caught up, and joins the voters when it is level). */
        STARTED,
        /** Nothing to do: the server is already a voter (add). */
        ALREADY_MEMBER,
        /** Nothing to do: the server is not a voter (remove). */
        NOT_A_MEMBER,
        NOT_LEADER,
        /** Try again shortly: an earlier change is not committed yet, or this leader has not yet committed an entry of its own term, or a leadership transfer is under way. */
        BUSY,
        /** Membership changes are not switched on ({@link RaftConfig#membership()}). */
        DISABLED,
        /** Removing the only voter would leave a group nobody could lead. */
        LAST_MEMBER
    }

    /** Told, on the node's own thread, which servers this node must be able to send messages to (everyone but itself). */
    public interface MembershipListener {
        void peersChanged(Map<Integer, String> peers);
    }

    private static final class Learner {
        final String info;
        final long since;

        Learner(String info, long since) {
            this.info = info;
            this.since = since;
        }
    }

    private record Removed(long index, long until, String info) {}

    /**
     * Servers that dropped out of the membership this node uses, still reachable for a few election timeouts. A follower must
     * keep answering the leader that removed itself (its replies are what let the removal commit) and one that was just
     * removed must still hear the answers to its last messages, so the layer above is told to keep them until this runs out.
     */
    private final Map<Integer, Removed> lingering = new HashMap<>();

    /** A learner that is still not level after this many election timeouts is dropped (the server may never have started). */
    private static final int LEARNER_GIVE_UP_ELECTION_TIMEOUTS = 200;

    public void setMembershipListener(MembershipListener listener) {
        this.membershipListener = listener;
        notifyPeers();
    }

    /** The voting servers of the membership in force, with their address texts. This node is in it unless it is a joiner or was removed. */
    public Map<Integer, String> members() {
        return active.members();
    }

    /** True if this node votes: it is in the membership in force. */
    public boolean isMember() {
        return active.contains(id);
    }

    /** True while the latest membership entry in this node's log is not yet committed. */
    public boolean configChangePending() {
        return !configLog.isEmpty() && configLog.lastKey() > commitIndex;
    }

    /** How many times the membership in force changed since this node started (entries added to its log, and their undoing). */
    public long membershipChanges() {
        return membershipChanges;
    }

    /** Servers this leader is catching up before they get a vote. */
    public Set<Integer> learnerIds() {
        return Set.copyOf(learners.keySet());
    }

    private int selfVote() {
        return active.contains(id) ? 1 : 0;
    }

    private Membership.Config configAt(long index) {
        Map.Entry<Long, Membership.Config> e = configLog.floorEntry(index);
        return e == null ? baseConfig : e.getValue();
    }

    /** Recomputes the voters and the majority from the latest membership entry in the log. */
    private void refreshConfig() {
        Membership.Config next = configLog.isEmpty() ? baseConfig : configLog.lastEntry().getValue();
        if (next.equals(active)) {
            return;
        }
        Membership.Config old = active;
        active = next;
        List<Integer> voters = new ArrayList<>();
        for (int member : next.ids()) {
            if (member != id) {
                voters.add(member);
            }
        }
        peers = List.copyOf(voters);
        majority = next.size() / 2 + 1;
        if (old != null) {
            for (Map.Entry<Integer, String> e : old.members().entrySet()) {
                if (e.getKey() != id && !next.contains(e.getKey())) {
                    lingering.put(e.getKey(), new Removed(0, ticks + 3L * config.electionTimeoutMaxTicks(), e.getValue()));
                }
            }
            lingering.keySet().removeIf(next::contains); // a change undone, or a server added back
            membershipChanges++;
            if (role == Role.LEADER) {
                syncLeaderState(old);
            }
        }
        notifyPeers();
    }

    private void syncLeaderState(Membership.Config old) {
        long next = storage.lastIndex() + 1;
        for (int peer : peers) {
            learners.remove(peer); // a learner that has just become a voter keeps the progress it made
            nextIndex.putIfAbsent(peer, next);
            matchIndex.putIfAbsent(peer, 0L);
        }
        long index = configLog.isEmpty() ? 0 : configLog.lastKey();
        for (Map.Entry<Integer, String> e : old.members().entrySet()) {
            int gone = e.getKey();
            if (gone != id && !active.contains(gone)) {
                // keep telling it, so that it learns it was removed and stays quiet instead of campaigning
                removedPending.put(gone, new Removed(index, ticks + 3L * config.electionTimeoutMaxTicks(), e.getValue()));
                nextIndex.putIfAbsent(gone, next);
                matchIndex.putIfAbsent(gone, 0L);
            }
        }
        forgetNonTargets();
    }

    private void forgetNonTargets() {
        nextIndex.keySet().removeIf(k -> !isTarget(k));
        matchIndex.keySet().removeIf(k -> !isTarget(k));
        ackedRound.keySet().removeIf(k -> !isTarget(k));
        snapshotSends.keySet().removeIf(k -> !isTarget(k));
    }

    private boolean isTarget(int server) {
        return peers.contains(server) || learners.containsKey(server) || removedPending.containsKey(server);
    }

    private void notifyPeers() {
        if (membershipListener == null) {
            return;
        }
        Map<Integer, String> all = new TreeMap<>();
        for (Map.Entry<Integer, String> e : active.members().entrySet()) {
            if (e.getKey() != id) {
                all.put(e.getKey(), e.getValue());
            }
        }
        for (Map.Entry<Integer, Learner> e : learners.entrySet()) {
            all.put(e.getKey(), e.getValue().info);
        }
        for (Map.Entry<Integer, Removed> e : removedPending.entrySet()) {
            all.put(e.getKey(), e.getValue().info());
        }
        for (Map.Entry<Integer, Removed> e : lingering.entrySet()) {
            all.putIfAbsent(e.getKey(), e.getValue().info());
        }
        membershipListener.peersChanged(all);
    }

    /** Rebuilds the membership log from the entries after the snapshot. Used at start and after a snapshot is installed. */
    private void rebuildConfigFromLog() {
        configLog.clear();
        if (membershipEnabled) {
            for (long i = storage.snapshotIndex() + 1; i <= storage.lastIndex(); i++) {
                LogEntry entry = storage.entry(i);
                if (Membership.isEntry(entry.command())) {
                    configLog.put(i, Membership.decodeEntry(entry.command()));
                }
            }
        }
        refreshConfig();
    }

    private void noteTruncated(long fromIndex) {
        if (membershipEnabled && !configLog.tailMap(fromIndex, true).isEmpty()) {
            configLog.tailMap(fromIndex, true).clear();
            refreshConfig();
        }
    }

    private void noteAppended(long firstIndex, List<LogEntry> added) {
        if (!membershipEnabled) {
            return;
        }
        boolean any = false;
        for (int i = 0; i < added.size(); i++) {
            byte[] command = added.get(i).command();
            if (Membership.isEntry(command)) {
                configLog.put(firstIndex + i, Membership.decodeEntry(command));
                any = true;
            }
        }
        if (any) {
            refreshConfig();
        }
    }

    /** After a snapshot at {@code index}: entries up to it are gone from the log, so their membership is folded into the base. */
    private void compactConfigLog(long index) {
        if (!membershipEnabled) {
            return;
        }
        Membership.Config atIndex = configAt(index);
        configLog.headMap(index, true).clear();
        baseConfig = atIndex;
    }

    private boolean canStartChange() {
        if (!config.faults().contains(RaftConfig.Fault.MEMBERSHIP_ALLOW_CONCURRENT_CHANGES) && configChangePending()) {
            return false;
        }
        if (commitIndex < termStartIndex) {
            return false; // a new leader may not change membership before an entry of its own term is committed (Ongaro, 2015)
        }
        return transferTarget == -1;
    }

    /**
     * Adds server {@code newId} to the voters (one server at a time: Raft thesis chapter 4). The leader first replicates to it
     * as a non-voting <b>learner</b>, so a slow or empty server cannot stall commits, and only when it is level appends the
     * membership entry. That entry takes effect on every server as soon as it is in its log, and the change is complete when
     * it commits. Returns at once; the caller watches {@link #members()}. The new server must be running as a joiner (see the
     * constructor) and reachable through the {@link MembershipListener}'s address text {@code info}.
     */
    public ChangeResult addServer(int newId, String info) {
        if (!membershipEnabled) {
            return ChangeResult.DISABLED;
        }
        if (role != Role.LEADER) {
            return ChangeResult.NOT_LEADER;
        }
        if (active.contains(newId)) {
            return ChangeResult.ALREADY_MEMBER;
        }
        if (newId == id) {
            return ChangeResult.BUSY; // this leader is on its way out; it cannot add itself back, another leader can once it has gone
        }
        if (learners.containsKey(newId)) {
            return ChangeResult.STARTED; // already being caught up
        }
        if (transferTarget != -1) {
            return ChangeResult.BUSY;
        }
        learners.put(newId, new Learner(info, ticks));
        nextIndex.put(newId, storage.lastIndex() + 1);
        matchIndex.put(newId, 0L);
        notifyPeers();
        sendAppend(newId);
        if (config.faults().contains(RaftConfig.Fault.MEMBERSHIP_SKIP_LEARNER_CATCHUP)) {
            maybePromoteLearners();
        }
        return ChangeResult.STARTED;
    }

    /**
     * Removes server {@code oldId} from the voters, one server at a time. The leader may remove itself: it then keeps leading
     * until the entry commits (counting only the remaining servers), asks the most up-to-date one to take over, and steps down.
     * A server that is only a learner is simply dropped.
     */
    public ChangeResult removeServer(int oldId) {
        if (!membershipEnabled) {
            return ChangeResult.DISABLED;
        }
        if (role != Role.LEADER) {
            return ChangeResult.NOT_LEADER;
        }
        if (learners.remove(oldId) != null) {
            forgetNonTargets();
            notifyPeers();
            return ChangeResult.STARTED;
        }
        if (!active.contains(oldId)) {
            return ChangeResult.NOT_A_MEMBER;
        }
        if (active.size() == 1) {
            return ChangeResult.LAST_MEMBER;
        }
        if (!canStartChange()) {
            return ChangeResult.BUSY;
        }
        proposeConfig(active.without(oldId));
        return ChangeResult.STARTED;
    }

    private void proposeConfig(Membership.Config next) {
        storage.append(List.of(new LogEntry(currentTerm, next.encodeEntry())));
        configLog.put(storage.lastIndex(), next);
        refreshConfig();
        broadcastAppend();
        advanceCommit();
    }

    /** Leader, once a tick: drop learners that never caught up, forget removed servers that were told long enough, promote learners that are level. */
    private void housekeepMembership() {
        if (!learners.isEmpty()) {
            long giveUp = (long) LEARNER_GIVE_UP_ELECTION_TIMEOUTS * config.electionTimeoutMaxTicks();
            if (learners.values().removeIf(l -> ticks - l.since > giveUp)) {
                forgetNonTargets();
                notifyPeers();
            }
        }
        if (!removedPending.isEmpty() && removedPending.values().removeIf(r -> ticks > r.until())) {
            forgetNonTargets();
            notifyPeers();
        }
        maybePromoteLearners();
    }

    /** Leader, after a reply from {@code from} made progress. */
    private void noteProgressOf(int from) {
        Removed removed = removedPending.get(from);
        if (removed != null && matchIndex.get(from) >= removed.index()) {
            removedPending.remove(from); // it holds the entry that removes it
            forgetNonTargets();
            notifyPeers();
        }
        maybePromoteLearners();
    }

    private void maybePromoteLearners() {
        if (role != Role.LEADER || learners.isEmpty() || !canStartChange()) {
            return;
        }
        boolean skip = config.faults().contains(RaftConfig.Fault.MEMBERSHIP_SKIP_LEARNER_CATCHUP);
        for (Map.Entry<Integer, Learner> e : new ArrayList<>(learners.entrySet())) {
            long match = matchIndex.getOrDefault(e.getKey(), 0L);
            boolean level = match > 0 && storage.lastIndex() - match <= config.maxEntriesPerMessage();
            if (skip || level) {
                proposeConfig(active.with(e.getKey(), e.getValue().info)); // one change at a time: the rest wait
                return;
            }
        }
    }

    /** Leader only: the entry that removes this leader has committed. Hand over to the most up-to-date server and stop leading. */
    private void afterCommitAdvanced() {
        if (role != Role.LEADER || active.contains(id) || configLog.isEmpty() || commitIndex < configLog.lastKey()) {
            return;
        }
        int best = -1;
        long bestMatch = -1;
        for (int peer : peers) {
            long match = matchIndex.getOrDefault(peer, 0L);
            if (match > bestMatch) {
                best = peer;
                bestMatch = match;
            }
        }
        if (best != -1) {
            transport.send(best, new RaftMessage.TimeoutNow(currentTerm));
        }
        becomeFollower(currentTerm, -1);
    }

    // ------------------------------------------------------------------ leadership transfer

    /** What {@link #transferLeadership} did. */
    public enum TransferResult { STARTED, NOT_LEADER, NOT_A_PEER, ALREADY_LEADER }

    /**
     * Hands leadership to {@code target} (Raft thesis section 3.10). The leader stops accepting new writes, brings the
     * target's log up to date, then sends it a TimeoutNow, on which the target starts an election at once (no pre-vote,
     * no waiting). Its term is higher, so this leader steps down when it hears it. Nothing here weakens safety: it only
     * causes an election, and elections obey the usual voting rules. If the target has not taken over within an election
     * timeout the transfer is abandoned and this node carries on as leader. Returns at once; the caller watches for the
     * target to become leader.
     */
    public TransferResult transferLeadership(int target) {
        if (role != Role.LEADER) {
            return TransferResult.NOT_LEADER;
        }
        if (target == id) {
            return TransferResult.ALREADY_LEADER;
        }
        if (!peers.contains(target)) {
            return TransferResult.NOT_A_PEER;
        }
        transferTarget = target;
        transferStartedAt = ticks;
        timeoutNowSent = false;
        transfersStarted++;
        if (config.faults().contains(RaftConfig.Fault.TRANSFER_SKIP_CATCHUP) || matchIndex.get(target) >= storage.lastIndex()) {
            sendTimeoutNow();
        } else {
            sendAppend(target); // the catch-up; the reply that shows it is level triggers the TimeoutNow
        }
        return TransferResult.STARTED;
    }

    private void sendTimeoutNow() {
        if (timeoutNowSent || transferTarget == -1) {
            return;
        }
        timeoutNowSent = true;
        transport.send(transferTarget, new RaftMessage.TimeoutNow(currentTerm));
    }

    private void onTimeoutNow(int from, RaftMessage.TimeoutNow m) {
        boolean fromMyLeader = role == Role.FOLLOWER && from == leaderId && m.term() == currentTerm;
        if (!fromMyLeader && !config.faults().contains(RaftConfig.Fault.TIMEOUT_NOW_FROM_ANYONE)) {
            return; // not from the leader this node follows, or from an old term: ignore
        }
        if (membershipEnabled && !active.contains(id)) {
            return; // not a voter
        }
        timeoutNowReceived++;
        startElection();
    }

    // ------------------------------------------------------------------ elections

    /** The election timeout fired. With pre-vote on, first find out whether an election could succeed. */
    private void electionTimeoutFired() {
        if (!config.preVote() || peers.isEmpty()) {
            startElection();
            return;
        }
        resetElectionTimer(); // also retries the pre-vote after another timeout if this one gets no majority
        preCandidate = true;  // after the reset, which clears it
        // This node no longer hears the leader, so it stops claiming there is one. That also means it will not refuse
        // another follower's pre-vote on the grounds that "my leader is alive", which would let followers that time out
        // together block each other after a leader crash.
        leaderId = -1;
        // A candidate whose election failed (a split vote) starts over from the follower state: with the term unchanged
        // it asks again before raising the term further. Replies are only counted by a follower.
        role = Role.FOLLOWER;
        preVotesGranted.clear();
        preVotesGranted.add(id);
        preVoteRoundsStarted++;
        long lastIndex = storage.lastIndex();
        RaftMessage.PreVote request = new RaftMessage.PreVote(currentTerm + 1, id, lastIndex, storage.termAt(lastIndex));
        for (int peer : peers) {
            transport.send(peer, request);
        }
    }

    /** Would this node vote for a candidate whose log ends at (lastLogIndex, lastLogTerm)? */
    private boolean candidateLogUpToDate(long lastLogIndex, long lastLogTerm) {
        long myLastIndex = storage.lastIndex();
        long myLastTerm = storage.termAt(myLastIndex);
        return lastLogTerm > myLastTerm || (lastLogTerm == myLastTerm && lastLogIndex >= myLastIndex);
    }

    /** True while this node believes a leader is alive: it is the leader, or it heard from one within a timeout. */
    private boolean leaderIsAlive() {
        if (role == Role.LEADER) {
            return true;
        }
        return role == Role.FOLLOWER && leaderId != -1 && electionElapsed < config.electionTimeoutMinTicks();
    }

    private void onPreVote(int from, RaftMessage.PreVote m) {
        boolean grant = false;
        if (config.preVote() && m.term() > currentTerm
                && (!leaderIsAlive() || config.faults().contains(RaftConfig.Fault.PREVOTE_IGNORE_LEADER_LEASE))
                && candidateLogUpToDate(m.lastLogIndex(), m.lastLogTerm())) {
            grant = true;
        }
        if (!grant) {
            preVotesDenied++;
        }
        // Nothing changes here: no term, no vote, no timer reset.
        transport.send(from, new RaftMessage.PreVoteReply(grant ? m.term() : currentTerm, grant));
    }

    private void onPreVoteReply(int from, RaftMessage.PreVoteReply m) {
        if (!preCandidate || role != Role.FOLLOWER || !m.granted() || m.term() != currentTerm + 1
                || (membershipEnabled && !peers.contains(from))) {
            return;
        }
        preVotesGranted.add(from);
        if (preVotesGranted.size() >= majority) {
            preCandidate = false;
            startElection();
        }
    }

    private void startElection() {
        preCandidate = false;
        role = Role.CANDIDATE;
        currentTerm++;
        votedFor = id;
        storage.saveTermAndVote(currentTerm, votedFor);
        leaderId = -1;
        votesGranted.clear();
        votesGranted.add(id);
        resetElectionTimer();
        if (votesGranted.size() >= majority) {
            becomeLeader();
            return;
        }
        long lastIndex = storage.lastIndex();
        RaftMessage.RequestVote request =
                new RaftMessage.RequestVote(currentTerm, id, lastIndex, storage.termAt(lastIndex));
        for (int peer : peers) {
            transport.send(peer, request);
        }
    }

    private void onRequestVote(int from, RaftMessage.RequestVote m) {
        boolean grant = false;
        if (m.term() == currentTerm && (votedFor == -1 || votedFor == m.candidateId())) {
            long myLastIndex = storage.lastIndex();
            long myLastTerm = storage.termAt(myLastIndex);
            boolean candidateUpToDate = m.lastLogTerm() > myLastTerm
                    || (m.lastLogTerm() == myLastTerm && m.lastLogIndex() >= myLastIndex);
            if (candidateUpToDate || config.faults().contains(RaftConfig.Fault.SKIP_LOG_UP_TO_DATE_CHECK)) {
                grant = true;
                votedFor = m.candidateId();
                storage.saveTermAndVote(currentTerm, votedFor); // durable before the vote leaves this node
                resetElectionTimer();
            }
        }
        transport.send(from, new RaftMessage.RequestVoteReply(currentTerm, grant));
    }

    private void onRequestVoteReply(int from, RaftMessage.RequestVoteReply m) {
        if (role != Role.CANDIDATE || m.term() != currentTerm || !m.voteGranted()
                || (membershipEnabled && !peers.contains(from))) {
            return;
        }
        votesGranted.add(from);
        if (votesGranted.size() >= majority) {
            becomeLeader();
        }
    }

    private void becomeLeader() {
        role = Role.LEADER;
        leaderId = id;
        transferTarget = -1;
        learners.clear();
        removedPending.clear();
        heartbeatElapsed = 0;
        quorumElapsed = 0;
        heardFrom.clear();
        nextIndex.clear();
        matchIndex.clear();
        long next = storage.lastIndex() + 1;
        for (int peer : peers) {
            nextIndex.put(peer, next);
            matchIndex.put(peer, 0L);
        }
        // Entries from earlier terms only become committed once an entry of THIS term is committed after them.
        storage.append(List.of(LogEntry.noop(currentTerm)));
        termStartIndex = storage.lastIndex();
        ackedRound.clear();
        snapshotSends.clear();
        broadcastAppend();
        advanceCommit();
    }

    private void becomeFollower(long term, int leader) {
        if (term > currentTerm) {
            currentTerm = term;
            votedFor = -1;
            storage.saveTermAndVote(currentTerm, votedFor);
            incoming = null; // a half-received snapshot belongs to a leader of an older term
        }
        boolean wasLeader = role == Role.LEADER;
        transferTarget = -1;
        role = Role.FOLLOWER;
        leaderId = leader;
        resetElectionTimer();
        if (wasLeader) {
            failPendingReads();
            snapshotSends.clear();
            learners.clear();
            removedPending.clear();
        }
    }

    private void resetElectionTimer() {
        preCandidate = false; // anything that restarts the wait (a leader's message, a vote given) ends a pre-vote
        electionElapsed = 0;
        int min = config.electionTimeoutMinTicks();
        int max = config.electionTimeoutMaxTicks();
        electionTimeout = min + (max > min ? random.nextInt(max - min + 1) : 0);
    }

    // ------------------------------------------------------------------ replication: follower side

    private void onAppendEntries(int from, RaftMessage.AppendEntries m) {
        if (m.term() < currentTerm) {
            transport.send(from, new RaftMessage.AppendEntriesReply(currentTerm, false, 0, 0, 0));
            return;
        }
        if (role == Role.LEADER) {
            // Two leaders in one term would break Raft's central guarantee.
            throw new IllegalStateException("node " + id + " is leader of term " + currentTerm
                    + " and received AppendEntries from " + from + " for the same term");
        }
        role = Role.FOLLOWER; // a candidate that hears from a leader of its own term gives up
        leaderId = m.leaderId();
        preCandidate = false; // a live leader: no need to find out whether an election could succeed
        electionElapsed = 0;

        long prevIndex = m.prevLogIndex();
        long prevTerm = m.prevLogTerm();
        List<LogEntry> entries = m.entries();
        long base = storage.snapshotIndex();
        if (prevIndex < base) {
            // The leader starts before this node's snapshot. Everything up to the snapshot is committed, so the leader
            // holds it too and it matches: skip those entries and continue from the snapshot point.
            long gap = base - prevIndex;
            entries = entries.size() >= gap ? entries.subList((int) gap, entries.size()) : List.of();
            prevIndex = base;
            prevTerm = storage.snapshotTerm();
        }
        long lastIndex = storage.lastIndex();
        if (prevIndex > lastIndex) {
            transport.send(from, new RaftMessage.AppendEntriesReply(currentTerm, false, 0, lastIndex + 1, 0, m.readRound()));
            return;
        }
        if (prevIndex > 0 && storage.termAt(prevIndex) != prevTerm) {
            long conflictTerm = storage.termAt(prevIndex);
            long conflictIndex = prevIndex;
            while (conflictIndex > base + 1 && storage.termAt(conflictIndex - 1) == conflictTerm) {
                conflictIndex--;
            }
            transport.send(from, new RaftMessage.AppendEntriesReply(currentTerm, false, 0, conflictIndex, conflictTerm, m.readRound()));
            return;
        }

        // The entry before the new ones matches. Add the new ones, deleting only what truly conflicts.
        if (config.faults().contains(RaftConfig.Fault.TRUNCATE_ON_EVERY_APPEND)) {
            if (storage.lastIndex() > prevIndex) {
                storage.truncateFrom(prevIndex + 1);
                noteTruncated(prevIndex + 1);
            }
            storage.append(entries);
            noteAppended(prevIndex + 1, entries);
        } else {
            long index = prevIndex;
            for (int i = 0; i < entries.size(); i++) {
                index++;
                if (index <= storage.lastIndex()) {
                    if (storage.termAt(index) == entries.get(i).term()) {
                        continue; // already have this entry (a duplicate or reordered message)
                    }
                    storage.truncateFrom(index); // a real conflict: the leader's log wins
                    noteTruncated(index);
                }
                List<LogEntry> added = entries.subList(i, entries.size());
                storage.append(added);
                noteAppended(index, added);
                break;
            }
        }
        long lastNew = prevIndex + entries.size();
        long newCommit = config.faults().contains(RaftConfig.Fault.COMMIT_PAST_VERIFIED_ENTRIES)
                ? Math.min(m.leaderCommit(), storage.lastIndex())
                : Math.min(m.leaderCommit(), lastNew);
        if (newCommit > commitIndex) {
            commitIndex = newCommit;
            applyCommitted();
        }
        transport.send(from, new RaftMessage.AppendEntriesReply(currentTerm, true, lastNew, 0, 0, m.readRound()));
    }

    // ------------------------------------------------------------------ replication: leader side

    private void broadcastAppend() {
        for (int peer : peers) {
            sendAppend(peer);
        }
        if (!learners.isEmpty() || !removedPending.isEmpty()) {
            for (int peer : List.copyOf(learners.keySet())) {
                sendAppend(peer);
            }
            for (int peer : List.copyOf(removedPending.keySet())) {
                sendAppend(peer);
            }
        }
    }

    private void sendAppend(int peer) {
        if (role != Role.LEADER) {
            return;
        }
        long next = nextIndex.get(peer);
        if (next <= storage.snapshotIndex()) {
            sendSnapshot(peer); // the entries this follower needs were compacted away
            return;
        }
        long prev = next - 1;
        long last = Math.min(storage.lastIndex(), next + config.maxEntriesPerMessage() - 1);
        List<LogEntry> entries = next <= last ? storage.slice(next, last) : List.of();
        transport.send(peer, new RaftMessage.AppendEntries(currentTerm, id, prev, storage.termAt(prev), entries, commitIndex, readRound));
    }

    private void sendSnapshot(int peer) {
        SnapshotSend send = snapshotSends.get(peer);
        if (send == null || send.index != storage.snapshotIndex()) {
            send = new SnapshotSend(storage.snapshot()); // a new snapshot replaces one in progress: start over
            snapshotSends.put(peer, send);
        }
        if (send.sentAt >= 0 && ticks - send.sentAt < Math.max(1, config.electionTimeoutMinTicks() / 2)) {
            return; // a chunk is already on its way; do not flood a slow follower
        }
        if (send.sentAt >= 0) {
            send.offset = send.followerOffset; // no progress for a while: continue from what the follower says it holds
        }
        sendChunk(peer, send);
    }

    private void sendChunk(int peer, SnapshotSend send) {
        int total = send.state.length;
        int from = (int) send.offset;
        int to = (int) Math.min((long) total, (long) from + config.snapshotChunkBytes());
        send.sentAt = ticks;
        snapshotChunksSent++;
        transport.send(peer, new RaftMessage.InstallSnapshot(currentTerm, id, send.index, send.term, from,
                java.util.Arrays.copyOfRange(send.state, from, to), to == total));
    }

    private void onSnapshotChunkReply(int from, RaftMessage.SnapshotChunkReply m) {
        if (role != Role.LEADER || m.term() != currentTerm) {
            return;
        }
        SnapshotSend send = snapshotSends.get(from);
        if (send == null || send.index != m.lastIncludedIndex() || m.nextOffset() >= send.state.length) {
            return; // not the transfer in progress (a late reply), or nonsense: a reply to a non-final chunk is below the total
        }
        heardFrom.add(from);
        send.followerOffset = m.nextOffset();
        if (m.nextOffset() > send.offset) {
            send.offset = m.nextOffset(); // progress: send the next chunk now
            sendChunk(from, send);
        }
        // a reply that is not ahead of what is already acknowledged is a duplicate, a late reply or a request to go back:
        // the timer in sendSnapshot resends from what the follower says it holds
    }

    private void onInstallSnapshot(int from, RaftMessage.InstallSnapshot m) {
        if (m.term() < currentTerm) {
            transport.send(from, new RaftMessage.AppendEntriesReply(currentTerm, false, 0, 0, 0));
            return;
        }
        if (role == Role.LEADER) {
            throw new IllegalStateException("node " + id + " is leader of term " + currentTerm
                    + " and received InstallSnapshot from " + from + " for the same term");
        }
        role = Role.FOLLOWER;
        leaderId = m.leaderId();
        preCandidate = false; // a live leader: no need to find out whether an election could succeed
        electionElapsed = 0;

        long index = m.lastIncludedIndex();
        if (index <= commitIndex && !config.faults().contains(RaftConfig.Fault.INSTALL_STALE_SNAPSHOT)) {
            // Everything the snapshot covers is already committed here, so it matches the leader's log. Installing it
            // would roll the state machine back.
            incoming = null;
            transport.send(from, new RaftMessage.AppendEntriesReply(currentTerm, true, index, 0, 0));
            return;
        }
        boolean ignoreOffset = config.faults().contains(RaftConfig.Fault.SNAPSHOT_CHUNK_IGNORE_OFFSET);
        boolean sameTransfer = incoming != null && incoming.term == m.term() && incoming.leader == m.leaderId()
                && incoming.index == index && incoming.lastTerm == m.lastIncludedTerm();
        if (!sameTransfer) {
            // Chunks of snapshots taken by different servers can differ byte for byte even at the same log index, so
            // pieces of two transfers must never be mixed: a new transfer has to start at the beginning.
            if (m.offset() != 0 && !ignoreOffset) {
                transport.send(from, new RaftMessage.SnapshotChunkReply(currentTerm, index, 0));
                return;
            }
            incoming = new IncomingSnapshot(m.term(), m.leaderId(), index, m.lastIncludedTerm());
        }
        if (!ignoreOffset && m.offset() != incoming.received) {
            // a duplicate (offset below what we hold) or a gap (above it): say where the next byte belongs
            transport.send(from, new RaftMessage.SnapshotChunkReply(currentTerm, index, incoming.received));
            return;
        }
        if ((long) incoming.received + m.data().length > maxSnapshotBytes) {
            incoming = null; // a snapshot larger than this node accepts: refuse it, the leader will not make progress
            return;
        }
        incoming.append(m.data());
        snapshotChunksReceived++;
        if (!m.done()) {
            transport.send(from, new RaftMessage.SnapshotChunkReply(currentTerm, index, incoming.received));
            return;
        }
        byte[] state = java.util.Arrays.copyOf(incoming.buffer, incoming.received);
        long snapshotTerm = incoming.lastTerm;
        incoming = null;
        Membership.Unwrapped wrapped = Membership.unwrapSnapshot(state);
        stateMachine.restore(wrapped != null ? wrapped.state() : state); // throws before changing anything if the state is unusable
        storage.installSnapshot(index, snapshotTerm, state); // durable before we acknowledge (with the membership header, so it can be passed on)
        if (wrapped != null) {
            baseConfig = wrapped.config();
        }
        rebuildConfigFromLog();
        commitIndex = index;
        lastApplied = index;
        snapshotsInstalled++;
        transport.send(from, new RaftMessage.AppendEntriesReply(currentTerm, true, index, 0, 0));
    }

    private void onAppendEntriesReply(int from, RaftMessage.AppendEntriesReply m) {
        if (role != Role.LEADER || m.term() != currentTerm) {
            return; // stale, or this node is no longer leading
        }
        if (!nextIndex.containsKey(from)) {
            return; // a reply from a server this leader no longer replicates to
        }
        ackedRound.merge(from, m.readRound(), Math::max); // max(): a delayed reply never lowers what is proven
        handleAppendReply(from, m);
        serveReads();
    }

    private void handleAppendReply(int from, RaftMessage.AppendEntriesReply m) {
        heardFrom.add(from);
        SnapshotSend transfer = snapshotSends.get(from);
        if (transfer != null && m.success() && m.matchIndex() >= transfer.index) {
            snapshotSends.remove(from); // the follower holds the snapshot: done
        }
        if (m.success()) {
            // max(): a delayed or duplicated reply must never move a peer's progress backwards
            long before = matchIndex.get(from);
            matchIndex.merge(from, m.matchIndex(), Math::max);
            long match = matchIndex.get(from);
            if (nextIndex.get(from) < match + 1) {
                nextIndex.put(from, match + 1);
            }
            advanceCommit();
            if (role != Role.LEADER) {
                return; // that commit removed this leader from the group and it stepped down
            }
            if (from == transferTarget && matchIndex.get(from) >= storage.lastIndex()) {
                sendTimeoutNow(); // the target now holds every entry this leader has
            }
            // Keep a lagging follower catching up without waiting for the next heartbeat, but only when this reply
            // made progress. Answering every (possibly duplicated) reply with another message would let duplicates
            // multiply; the heartbeat retries anything else.
            if (match > before && nextIndex.get(from) <= storage.lastIndex()) {
                sendAppend(from);
            }
            if (membershipEnabled) {
                noteProgressOf(from); // last: it may stop replicating to this server, which forgets its progress
            }
            return;
        }
        long next = m.conflictIndex();
        if (m.conflictTerm() > 0) {
            // If this leader has entries of the follower's conflicting term, resume right after the last of them.
            long lastOfTerm = 0;
            for (long i = storage.lastIndex(); i > storage.snapshotIndex(); i--) {
                long t = storage.termAt(i);
                if (t == m.conflictTerm()) {
                    lastOfTerm = i;
                    break;
                }
                if (t < m.conflictTerm()) {
                    break;
                }
            }
            if (lastOfTerm > 0) {
                next = lastOfTerm + 1;
            }
        }
        next = Math.max(next, matchIndex.get(from) + 1);
        if (next < nextIndex.get(from)) {
            nextIndex.put(from, next);
            sendAppend(from); // only when the probe point moved back; a duplicate or stale failure changes nothing
        }
    }

    private void advanceCommit() {
        for (long n = storage.lastIndex(); n > commitIndex; n--) {
            if (storage.termAt(n) != currentTerm
                    && !config.faults().contains(RaftConfig.Fault.COMMIT_OLD_TERMS_BY_COUNTING)) {
                break; // only entries of the current term are committed by counting replicas (Raft section 5.4.2)
            }
            int replicas = selfVote();
            for (int peer : peers) {
                if (matchIndex.get(peer) >= n) {
                    replicas++;
                }
            }
            if (replicas >= majority) {
                commitIndex = n;
                applyCommitted();
                if (membershipEnabled) {
                    afterCommitAdvanced();
                }
                return;
            }
        }
    }

    private void applyCommitted() {
        while (lastApplied < commitIndex) {
            lastApplied++;
            LogEntry entry = storage.entry(lastApplied);
            boolean snapshotDue = snapshotDue();
            byte[] early = snapshotDue && config.faults().contains(RaftConfig.Fault.SNAPSHOT_BEFORE_APPLY)
                    ? snapshotState() : null;
            if (!entry.isNoop() && !(membershipEnabled && Membership.isEntry(entry.command()))) {
                stateMachine.apply(lastApplied, entry.command());
            }
            if (snapshotDue) {
                takeSnapshot(early);
            }
        }
        serveReads();
    }

    private boolean snapshotDue() {
        return config.snapshotEvery() > 0 && lastApplied - storage.snapshotIndex() >= config.snapshotEvery();
    }

    private byte[] snapshotState() {
        byte[] state = stateMachine.snapshot();
        if (membershipEnabled) {
            state = Membership.wrapSnapshot(configAt(lastApplied), state);
        }
        return state.length > maxSnapshotBytes ? null : state;
    }

    /** Records the state as of {@code lastApplied} and drops the log entries it covers. */
    private void takeSnapshot(byte[] precomputed) {
        if (precomputed == null && snapshotWorker != null) {
            takeSnapshotInBackground();
            return;
        }
        byte[] state = precomputed != null ? precomputed : snapshotState();
        if (state == null) {
            snapshotsSkipped++; // too large to send in one message: keep the log instead
            return;
        }
        storage.installSnapshot(lastApplied, storage.termAt(lastApplied), state);
        snapshotsTaken++;
        compactConfigLog(lastApplied);
    }

    /**
     * Freezes the state as of {@code lastApplied} (fast: copies references), then lets the worker encode and write it while
     * this node goes on. The snapshot becomes the storage's snapshot only in {@link #snapshotFinished}, which runs back on
     * this thread; commands applied meanwhile are not in it, and stay in the log.
     */
    private void takeSnapshotInBackground() {
        if (snapshotInFlight) {
            return; // one at a time; snapshotFinished starts another if one is still due by then
        }
        long index = lastApplied;
        long term = storage.termAt(index);
        StateMachine.SnapshotCapture capture = stateMachine.captureSnapshot();
        Membership.Config configAtIndex = membershipEnabled ? configAt(index) : null; // frozen now, with the state
        snapshotInFlight = true;
        snapshotWorker.submit(() -> {
            try {
                byte[] state = capture.serialize();
                if (configAtIndex != null) {
                    state = Membership.wrapSnapshot(configAtIndex, state);
                }
                if (state.length > maxSnapshotBytes) {
                    return new SnapshotOutcome(null, true, null);
                }
                return new SnapshotOutcome(storage.prepareSnapshot(index, term, state), false, null);
            } catch (Throwable t) {
                return new SnapshotOutcome(null, false, t);
            }
        }, this::snapshotFinished);
    }

    private void snapshotFinished(SnapshotOutcome outcome) {
        snapshotInFlight = false;
        if (outcome.failure() != null) {
            // the same response as a failed write on this thread: stop rather than carry on with a log that cannot be trimmed
            throw new IllegalStateException("background snapshot failed", outcome.failure());
        }
        if (outcome.tooLarge()) {
            snapshotsSkipped++;
            return;
        }
        // A snapshot at or after this one may have been installed from a leader meanwhile; then this one is simply old.
        if (storage.commitSnapshot(outcome.prepared())) {
            snapshotsTaken++;
            compactConfigLog(outcome.prepared().index());
        }
        // Writes that were applied while this one ran were each "due" but could not start. If nothing more is applied
        // (the cluster went idle) no later apply would start the next one, and the log would stay longer than
        // snapshotEvery until the next write. Not after a too-large result: that returns above, so an oversized state
        // does not resubmit itself in a loop.
        if (snapshotDue()) {
            takeSnapshotInBackground();
        }
    }

    /** For diagnostics and tests. */
    List<LogEntry> logCopy() {
        List<LogEntry> out = new ArrayList<>();
        for (long i = storage.snapshotIndex() + 1; i <= storage.lastIndex(); i++) {
            out.add(storage.entry(i));
        }
        return out;
    }
}
