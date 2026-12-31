package dev.kvstore.raft;

import com.google.protobuf.ByteString;
import dev.kvstore.proto.AppendRequest;
import dev.kvstore.proto.AppendResponse;
import dev.kvstore.proto.GroupStatus;
import dev.kvstore.proto.KeyValue;
import dev.kvstore.proto.LogEntry;
import dev.kvstore.proto.SnapshotChunk;
import dev.kvstore.proto.SnapshotResponse;
import dev.kvstore.proto.VoteRequest;
import dev.kvstore.proto.VoteResponse;
import java.io.Closeable;
import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Deque;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * One member of one Raft group: leader election, log replication, snapshots and linearizable reads.
 *
 * <p>All state belongs to a single thread, so there are no locks. Each turn of its loop drains the
 * messages that have arrived, sends new entries to followers, syncs the log once for all of them,
 * and only then answers anyone who depends on that sync. Batching therefore grows with load.
 *
 * <p>Beyond the basic algorithm: pre-votes (a node returning from a partition does not depose a
 * healthy leader), a leader that loses its majority steps down, and reads that confirm leadership
 * with a round of messages instead of writing to the log (ReadIndex).
 */
public final class RaftNode implements Closeable {
    private static final Logger LOG = Logger.getLogger(RaftNode.class.getName());
    private static final int MAX_EVENTS_PER_TURN = 2048;

    /** This node's role in its group. */
    public enum Role { FOLLOWER, CANDIDATE, LEADER }

    private static final class Peer {
        final int id;
        long next;
        long match;
        boolean inflight;
        long ackedReadSeq; // newest read whose leadership check this peer has confirmed
        long lastContact;
        long nextHeartbeat;
        StateMachine.SnapshotReader snapshot;
        SnapshotChunk unackedChunk;

        Peer(int id) {
            this.id = id;
        }

        void closeSnapshot() throws IOException {
            if (snapshot != null) {
                snapshot.close();
                snapshot = null;
                unackedChunk = null;
            }
        }
    }

    private record Proposal(long term, CompletableFuture<Void> done) {}

    private record Read(long seq, long index, CompletableFuture<Void> ready) {}

    /** An answer that promises durability, so it has to wait for the next sync. */
    private record Answer(CompletableFuture<AppendResponse> to, AppendResponse value) {}

    private interface Event {
        void run() throws IOException;

        /** Called instead of run() if the node stops first. */
        default void cancel() {}
    }

    private final RaftConfig config;
    private final Transport transport;
    private final StateMachine machine;
    private final HardState hard;
    private final WriteAheadLog log;
    private final Consumer<Throwable> onFatal;
    private final Thread thread;
    private final LinkedBlockingQueue<Event> inbox = new LinkedBlockingQueue<>();

    private final Map<Integer, Peer> peers = new LinkedHashMap<>();
    private final Map<Long, Proposal> proposals = new LinkedHashMap<>();
    private final Deque<Read> reads = new ArrayDeque<>();
    private final List<Answer> afterSync = new ArrayList<>();
    private Role role = Role.FOLLOWER;
    private int leader;
    private long commitIndex;
    private long appliedIndex;
    private long electionDeadline;
    private long lastLeaderContact;
    private long termStartIndex; // the no-op this leader wrote at the start of its term
    private long readSeq;
    private long quorumCheckAt;
    private int votes;
    private long electionRound; // tells late vote answers from current ones
    private StateMachine.SnapshotWriter incoming;
    private long incomingIndex;
    private int incomingSequence;
    private volatile boolean stopped;
    private boolean crash;
    private byte[] tornWrite;
    private volatile GroupStatus status = GroupStatus.getDefaultInstance();

    public RaftNode(RaftConfig config, Path dir, long segmentBytes, boolean fsync, StateMachine machine,
                    Transport transport, Consumer<Throwable> onFatal) throws IOException {
        this.config = config;
        this.machine = machine;
        this.transport = transport;
        this.onFatal = onFatal;
        hard = new HardState(dir.resolve("state"));
        log = new WriteAheadLog(dir.resolve("wal"), segmentBytes, fsync);
        for (int p : config.peers()) {
            peers.put(p, new Peer(p));
        }
        long durable = machine.durableIndex();
        if (durable < log.firstIndex() - 1) {
            throw new IOException("log starts at " + log.firstIndex() + " but the state ends at " + durable);
        }
        if (log.termAt(durable) != machine.durableTerm()) {
            log.reset(durable, machine.durableTerm()); // crashed between installing a snapshot and resetting the log
        }
        commitIndex = appliedIndex = durable;
        thread = new Thread(this::loop, "raft-" + config.group() + "-node-" + config.nodeId());
        thread.setDaemon(true);
    }

    public void start() {
        long now = System.nanoTime();
        lastLeaderContact = now - ms(config.electionMaxMs());
        electionDeadline = now + (config.preferredLeader() ? ms(config.electionMinMs()) / 2 : electionTimeout());
        publishStatus();
        thread.start();
    }

    // ---- entry points, callable from any thread ----

    /** Replicates data; completes once it is committed and applied here. */
    public CompletableFuture<Void> propose(ByteString data) {
        CompletableFuture<Void> f = new CompletableFuture<>();
        submit(f, () -> {
            if (role != Role.LEADER) {
                f.completeExceptionally(new NotLeaderException(leader));
                return;
            }
            append(data);
            proposals.put(log.lastIndex(), new Proposal(hard.term(), f));
        });
        return f;
    }

    /** Completes once a local read is guaranteed to see every write acknowledged before this call. */
    public CompletableFuture<Void> readBarrier() {
        CompletableFuture<Void> f = new CompletableFuture<>();
        submit(f, () -> {
            if (role != Role.LEADER) {
                f.completeExceptionally(new NotLeaderException(leader));
                return;
            }
            // Until its first entry commits, a new leader does not know what its predecessor committed.
            reads.add(new Read(++readSeq, Math.max(commitIndex, termStartIndex), f));
        });
        return f;
    }

    public CompletableFuture<VoteResponse> onVote(VoteRequest r) {
        CompletableFuture<VoteResponse> f = new CompletableFuture<>();
        submit(f, () -> f.complete(handleVote(r)));
        return f;
    }

    public CompletableFuture<AppendResponse> onAppend(AppendRequest r) {
        CompletableFuture<AppendResponse> f = new CompletableFuture<>();
        submit(f, () -> afterSync.add(new Answer(f, handleAppend(r))));
        return f;
    }

    public CompletableFuture<SnapshotResponse> onSnapshot(SnapshotChunk c) {
        CompletableFuture<SnapshotResponse> f = new CompletableFuture<>();
        submit(f, () -> f.complete(handleSnapshot(c)));
        return f;
    }

    /** A recent view of this member, for monitoring. */
    public GroupStatus status() {
        return status;
    }

    private void submit(CompletableFuture<?> f, Event e) {
        inbox.add(new Event() {
            @Override
            public void run() throws IOException {
                e.run();
            }

            @Override
            public void cancel() {
                f.completeExceptionally(new NotLeaderException(0));
            }
        });
        if (stopped) {
            f.completeExceptionally(new NotLeaderException(0)); // the loop may never look at the inbox again
        }
    }

    // ---- the loop ----

    private void loop() {
        try {
            while (!stopped) {
                long wait = nextDeadline() - System.nanoTime();
                Event e = wait > 0 ? inbox.poll(wait, TimeUnit.NANOSECONDS) : inbox.poll();
                for (int n = 0; e != null; e = ++n < MAX_EVENTS_PER_TURN ? inbox.poll() : null) {
                    e.run();
                }
                if (stopped) {
                    break;
                }
                tick();
                if (role == Role.LEADER) {
                    replicate(); // followers can write while we do: our own copy counts only after the sync
                }
                log.sync();
                afterSync.forEach(a -> a.to().complete(a.value()));
                afterSync.clear();
                if (role == Role.LEADER) {
                    advanceCommit();
                }
                applyCommitted();
                serveReads();
                log.compactTo(Math.min(machine.durableIndex(), log.lastIndex() - config.trailingEntries()));
                publishStatus();
            }
        } catch (Throwable t) {
            // Carrying on after, say, a failed fsync could break promises already made. Stop instead.
            if (!stopped) {
                LOG.log(Level.SEVERE, thread.getName() + " stopped", t);
                stopped = true;
                onFatal.accept(t);
            }
        } finally {
            shutDown();
        }
    }

    private void shutDown() {
        stopped = true;
        failPending(0);
        afterSync.forEach(a -> a.to().completeExceptionally(new NotLeaderException(0)));
        for (Event e; (e = inbox.poll()) != null; ) {
            e.cancel();
        }
        try {
            if (incoming != null) {
                incoming.close();
            }
            for (Peer p : peers.values()) {
                p.closeSnapshot();
            }
            if (crash) {
                log.powerCut(tornWrite);
            } else {
                log.close();
            }
            machine.close();
        } catch (IOException | RuntimeException e) {
            LOG.log(Level.WARNING, "error while closing " + thread.getName(), e);
        }
    }

    private long nextDeadline() {
        if (role != Role.LEADER) {
            return electionDeadline;
        }
        long d = quorumCheckAt;
        for (Peer p : peers.values()) {
            if (!p.inflight) {
                d = Math.min(d, p.nextHeartbeat);
            }
        }
        return d;
    }

    private void tick() throws IOException {
        long now = System.nanoTime();
        if (role != Role.LEADER) {
            if (now - electionDeadline >= 0) {
                campaign(true);
            }
        } else if (now - quorumCheckAt >= 0) {
            long since = now - ms(config.electionMaxMs());
            long reachable = 1 + peers.values().stream().filter(p -> p.lastContact - since >= 0).count();
            if (reachable < config.majority()) {
                LOG.info(() -> thread.getName() + " lost contact with the majority");
                becomeFollower(hard.term(), 0);
            }
            quorumCheckAt = now + ms(config.electionMinMs());
        }
    }

    // ---- elections ----

    private void campaign(boolean preVote) throws IOException {
        role = Role.CANDIDATE;
        leader = 0;
        electionDeadline = System.nanoTime() + electionTimeout();
        if (!preVote) {
            hard.update(hard.term() + 1, config.nodeId());
        }
        votes = 1;
        long round = ++electionRound;
        if (votes >= config.majority()) { // a group of one
            electionWon(preVote);
            return;
        }
        VoteRequest request = VoteRequest.newBuilder()
                .setGroup(config.group())
                .setTerm(preVote ? hard.term() + 1 : hard.term())
                .setCandidate(config.nodeId())
                .setLastLogIndex(log.lastIndex())
                .setLastLogTerm(log.lastTerm())
                .setPreVote(preVote)
                .build();
        for (int p : peers.keySet()) {
            transport.requestVote(p, request, r -> inbox.add(() -> onVoteResponse(r, round, preVote)));
        }
    }

    private void onVoteResponse(VoteResponse r, long round, boolean preVote) throws IOException {
        if (r == null) {
            return;
        }
        if (r.getTerm() > hard.term()) {
            becomeFollower(r.getTerm(), 0);
            return;
        }
        if (role != Role.CANDIDATE || round != electionRound || !r.getGranted()) {
            return;
        }
        if (++votes == config.majority()) {
            electionWon(preVote);
        }
    }

    private void electionWon(boolean preVote) throws IOException {
        if (preVote) {
            campaign(false);
        } else {
            becomeLeader();
        }
    }

    private VoteResponse handleVote(VoteRequest r) throws IOException {
        boolean upToDate = r.getLastLogTerm() > log.lastTerm()
                || r.getLastLogTerm() == log.lastTerm() && r.getLastLogIndex() >= log.lastIndex();
        boolean granted;
        if (r.getPreVote()) {
            boolean leaderAlive = role == Role.LEADER
                    || System.nanoTime() - lastLeaderContact < ms(config.electionMinMs());
            granted = r.getTerm() > hard.term() && upToDate && !leaderAlive;
        } else {
            if (r.getTerm() > hard.term()) {
                becomeFollower(r.getTerm(), 0);
            }
            granted = r.getTerm() == hard.term() && upToDate
                    && (hard.votedFor() == 0 || hard.votedFor() == r.getCandidate());
            if (granted) {
                hard.update(hard.term(), r.getCandidate()); // durable before the answer leaves
                electionDeadline = System.nanoTime() + electionTimeout();
            }
        }
        return VoteResponse.newBuilder().setTerm(hard.term()).setGranted(granted).build();
    }

    private void becomeFollower(long term, int newLeader) throws IOException {
        if (term > hard.term()) {
            hard.update(term, 0);
        }
        if (role == Role.LEADER) {
            LOG.info(() -> thread.getName() + " stepped down in term " + hard.term());
            for (Peer p : peers.values()) {
                p.closeSnapshot();
            }
            electionDeadline = System.nanoTime() + electionTimeout();
        }
        role = Role.FOLLOWER;
        leader = newLeader;
        failPending(newLeader);
    }

    private void becomeLeader() throws IOException {
        LOG.info(() -> thread.getName() + " became leader in term " + hard.term());
        role = Role.LEADER;
        leader = config.nodeId();
        long now = System.nanoTime();
        for (Peer p : peers.values()) {
            p.next = log.lastIndex() + 1;
            p.match = 0;
            p.inflight = false;
            p.ackedReadSeq = 0;
            p.lastContact = now;
            p.nextHeartbeat = now;
        }
        readSeq = 0;
        quorumCheckAt = now + ms(config.electionMaxMs());
        append(ByteString.EMPTY); // entries of earlier terms commit only together with one of ours
        termStartIndex = log.lastIndex();
    }

    // ---- replication: leader ----

    private void append(ByteString data) throws IOException {
        log.append(LogEntry.newBuilder().setIndex(log.lastIndex() + 1).setTerm(hard.term()).setData(data).build());
    }

    private void replicate() throws IOException {
        long now = System.nanoTime();
        for (Peer p : peers.values()) {
            boolean due = now - p.nextHeartbeat >= 0;
            // After a failed call lastContact goes stale; then only heartbeats probe the peer.
            boolean responsive = now - p.lastContact < 2 * ms(config.heartbeatMs());
            boolean work = p.next <= log.lastIndex() || !reads.isEmpty() && p.ackedReadSeq < readSeq;
            if (!p.inflight && (due || responsive && work)) {
                p.nextHeartbeat = now + ms(config.heartbeatMs());
                p.inflight = true;
                if (p.snapshot != null || p.next < log.firstIndex()) {
                    sendSnapshotChunk(p);
                } else {
                    sendEntries(p);
                }
            }
        }
    }

    private void sendEntries(Peer p) {
        long prev = p.next - 1;
        AppendRequest request = AppendRequest.newBuilder()
                .setGroup(config.group())
                .setTerm(hard.term())
                .setLeader(config.nodeId())
                .setPrevIndex(prev)
                .setPrevTerm(log.termAt(prev))
                .setLeaderCommit(commitIndex)
                .addAllEntries(log.entriesFrom(p.next, config.maxAppendBytes()))
                .build();
        long term = hard.term();
        long seq = readSeq;
        transport.appendEntries(p.id, request, r -> inbox.add(() -> {
            if (!acknowledge(p, term, r == null ? -1 : r.getTerm(), seq)) {
                return;
            }
            if (r.getSuccess()) {
                p.match = Math.max(p.match, r.getMatchIndex());
                p.next = p.match + 1;
            } else {
                p.next = Math.max(p.match + 1, Math.min(r.getConflictIndex(), prev));
            }
        }));
    }

    /** Common handling of answers. Returns whether the answer is a current one from the same term. */
    private boolean acknowledge(Peer p, long sentTerm, long answerTerm, long seq) throws IOException {
        if (answerTerm > hard.term()) {
            becomeFollower(answerTerm, 0);
        }
        if (role != Role.LEADER || hard.term() != sentTerm) {
            return false;
        }
        p.inflight = false;
        if (answerTerm < 0) {
            p.lastContact = Math.min(p.lastContact, System.nanoTime() - 2 * ms(config.heartbeatMs()));
            return false;
        }
        p.lastContact = System.nanoTime();
        p.ackedReadSeq = Math.max(p.ackedReadSeq, seq);
        return true;
    }

    private void sendSnapshotChunk(Peer p) throws IOException {
        if (p.snapshot == null) {
            p.snapshot = machine.snapshot();
            LOG.info(() -> thread.getName() + " sends node " + p.id + " a snapshot at " + p.snapshot.index());
        }
        if (p.unackedChunk == null) {
            p.unackedChunk = nextChunk(p, 0);
        }
        SnapshotChunk chunk = p.unackedChunk;
        long term = hard.term();
        long seq = readSeq;
        transport.installSnapshot(p.id, chunk, r -> inbox.add(() -> {
            if (!acknowledge(p, term, r == null ? -1 : r.getTerm(), seq)) {
                return; // the same chunk is sent again
            }
            if (!r.getSuccess()) {
                p.closeSnapshot(); // the follower lost its place: start over
            } else if (chunk.getDone()) {
                p.match = Math.max(p.match, chunk.getLastIndex());
                p.next = p.match + 1;
                p.closeSnapshot();
            } else {
                p.unackedChunk = nextChunk(p, chunk.getSequence() + 1);
            }
        }));
    }

    private SnapshotChunk nextChunk(Peer p, int sequence) throws IOException {
        List<KeyValue> pairs = p.snapshot.next(config.snapshotChunkBytes());
        SnapshotChunk.Builder b = SnapshotChunk.newBuilder()
                .setGroup(config.group())
                .setTerm(hard.term())
                .setLeader(config.nodeId())
                .setLastIndex(p.snapshot.index())
                .setLastTerm(p.snapshot.term())
                .setSequence(sequence)
                .addAllPairs(pairs);
        if (pairs.isEmpty()) {
            b.setDone(true).setSessions(ByteString.copyFrom(p.snapshot.sessions()));
        }
        return b.build();
    }

    private void advanceCommit() {
        long[] match = peers.values().stream().mapToLong(p -> p.match).toArray();
        long candidate = majorityReached(match, log.lastIndex());
        // Raft §5.4.2: only entries of the current term may be committed by counting copies.
        if (candidate > commitIndex && log.termAt(candidate) == hard.term()) {
            commitIndex = candidate;
        }
    }

    /** The largest value that a majority, this node included, has reached. */
    private long majorityReached(long[] others, long own) {
        long[] all = Arrays.copyOf(others, others.length + 1);
        all[others.length] = own;
        Arrays.sort(all);
        return all[all.length - config.majority()];
    }

    // ---- replication: follower ----

    /** Accepts the sender as leader of its term. False if its term is over. */
    private boolean followLeader(long term, int sender) throws IOException {
        if (term < hard.term()) {
            return false;
        }
        if (term > hard.term() || role != Role.FOLLOWER || leader != sender) {
            becomeFollower(term, sender);
        }
        lastLeaderContact = System.nanoTime();
        electionDeadline = lastLeaderContact + electionTimeout();
        return true;
    }

    private AppendResponse handleAppend(AppendRequest r) throws IOException {
        if (!followLeader(r.getTerm(), r.getLeader())) {
            return AppendResponse.newBuilder().setTerm(hard.term()).build();
        }
        AppendResponse.Builder answer = AppendResponse.newBuilder().setTerm(hard.term());
        long prev = r.getPrevIndex();
        long base = log.firstIndex() - 1; // everything up to here is committed, hence identical to the leader's
        if (prev > log.lastIndex()) {
            return answer.setConflictIndex(log.lastIndex() + 1).build();
        }
        if (prev >= base && log.termAt(prev) != r.getPrevTerm()) {
            long term = log.termAt(prev);
            long conflict = prev;
            while (conflict > commitIndex + 1 && log.termAt(conflict - 1) == term) {
                conflict--; // skip the whole term rather than one entry per round trip
            }
            return answer.setConflictIndex(conflict).build();
        }
        for (LogEntry e : r.getEntriesList()) {
            if (e.getIndex() <= base) {
                continue;
            }
            if (e.getIndex() <= log.lastIndex()) {
                if (log.termAt(e.getIndex()) == e.getTerm()) {
                    continue;
                }
                if (e.getIndex() <= commitIndex) {
                    throw new IllegalStateException("leader contradicts committed entry " + e.getIndex());
                }
                log.truncateFrom(e.getIndex());
            }
            log.append(e);
        }
        long match = prev + r.getEntriesCount();
        commitIndex = Math.max(commitIndex, Math.min(r.getLeaderCommit(), match));
        return answer.setSuccess(true).setMatchIndex(match).build();
    }

    private SnapshotResponse handleSnapshot(SnapshotChunk c) throws IOException {
        SnapshotResponse.Builder answer = SnapshotResponse.newBuilder();
        boolean current = followLeader(c.getTerm(), c.getLeader());
        answer.setTerm(hard.term());
        if (!current) {
            return answer.build();
        }
        if (c.getLastIndex() <= commitIndex) {
            // Already have all of it. Accepting every chunk lets the leader finish and move on.
            return answer.setSuccess(true).build();
        }
        if (c.getSequence() == 0) {
            if (incoming != null) {
                incoming.close();
            }
            incoming = machine.snapshotWriter();
            incomingIndex = c.getLastIndex();
            incomingSequence = 0;
        } else if (incoming == null || incomingIndex != c.getLastIndex() || c.getSequence() > incomingSequence) {
            return answer.build();
        } else if (c.getSequence() < incomingSequence) {
            return answer.setSuccess(true).build(); // a repeat of a chunk whose answer got lost
        }
        incoming.add(c.getPairsList());
        incomingSequence++;
        if (c.getDone()) {
            incoming.commit(c.getLastIndex(), c.getLastTerm(), c.getSessions().toByteArray());
            incoming = null;
            if (log.termAt(c.getLastIndex()) != c.getLastTerm()) {
                log.reset(c.getLastIndex(), c.getLastTerm());
            }
            commitIndex = appliedIndex = c.getLastIndex();
            LOG.info(() -> thread.getName() + " installed a snapshot at " + c.getLastIndex());
        }
        return answer.setSuccess(true).build();
    }

    // ---- applying and reading ----

    private void applyCommitted() throws IOException {
        while (appliedIndex < commitIndex) {
            LogEntry e = log.entry(appliedIndex + 1);
            machine.apply(e);
            appliedIndex++;
            Proposal p = proposals.remove(appliedIndex);
            if (p != null) {
                if (p.term() == e.getTerm()) {
                    p.done().complete(null);
                } else {
                    p.done().completeExceptionally(new NotLeaderException(leader));
                }
            }
        }
    }

    private void serveReads() {
        if (role != Role.LEADER || reads.isEmpty()) {
            return;
        }
        long[] acked = peers.values().stream().mapToLong(p -> p.ackedReadSeq).toArray();
        long confirmed = majorityReached(acked, readSeq);
        while (!reads.isEmpty() && reads.peek().seq() <= confirmed && reads.peek().index() <= appliedIndex) {
            reads.poll().ready().complete(null);
        }
    }

    private void failPending(int hint) {
        List<CompletableFuture<Void>> failed = new ArrayList<>();
        proposals.values().forEach(p -> failed.add(p.done()));
        reads.forEach(r -> failed.add(r.ready()));
        proposals.clear();
        reads.clear();
        failed.forEach(f -> f.completeExceptionally(new NotLeaderException(hint)));
    }

    // ---- misc ----

    private void publishStatus() {
        status = GroupStatus.newBuilder()
                .setGroup(config.group())
                .setRole(role.name())
                .setTerm(hard.term())
                .setLeader(leader)
                .setFirstIndex(log.firstIndex())
                .setLastIndex(log.lastIndex())
                .setCommitIndex(commitIndex)
                .setAppliedIndex(appliedIndex)
                .build();
    }

    private long electionTimeout() {
        return ms(ThreadLocalRandom.current().nextLong(config.electionMinMs(), config.electionMaxMs() + 1));
    }

    private static long ms(long millis) {
        return TimeUnit.MILLISECONDS.toNanos(millis);
    }

    /** Stops abruptly, losing unsynced log writes and leaving a torn record, as a power cut would. */
    void powerCut(byte[] torn) {
        inbox.add(() -> {
            crash = true;
            tornWrite = torn;
            stopped = true;
        });
        join();
    }

    @Override
    public void close() {
        inbox.add(() -> stopped = true);
        join();
    }

    private void join() {
        try {
            thread.join();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
