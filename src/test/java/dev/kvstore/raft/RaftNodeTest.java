package dev.kvstore.raft;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.protobuf.ByteString;
import dev.kvstore.proto.AppendRequest;
import dev.kvstore.raft.Linearizability.Op;
import dev.kvstore.storage.LsmStore;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

@Timeout(180)
class RaftNodeTest {
    private static final LsmStore.Options TINY = new LsmStore.Options(8 << 10, 3, 32 << 10, 8 << 10);

    @TempDir
    Path tmp;

    @Test
    void singleNodeCommitsOnItsOwn() throws Exception {
        try (SimCluster c = new SimCluster(tmp, 1, TINY, 50)) {
            c.put(1, "a", "1");
            assertEquals("1", c.get("a"));
        }
    }

    @Test
    void survivesTwoOfFiveNodesLosingPower() throws Exception {
        try (SimCluster c = new SimCluster(tmp, 5, TINY, 50)) {
            for (int i = 1; i <= 50; i++) {
                c.put(i, "k" + i, "v" + i);
            }
            int first = c.awaitLeader();
            int second = first % 5 + 1;
            c.powerCut(first);
            c.powerCut(second);
            for (int i = 51; i <= 100; i++) {
                c.put(i, "k" + i, "v" + i);
            }
            for (int i = 1; i <= 100; i++) {
                assertEquals("v" + i, c.get("k" + i));
            }
            c.start(first);
            c.start(second);
            c.awaitConverged();
            for (SimCluster.Member m : c.members.values()) {
                assertEquals("v77", SimCluster.local(m, "k77"));
            }
        }
    }

    @Test
    void refusesWritesWithoutAMajority() throws Exception {
        try (SimCluster c = new SimCluster(tmp, 3, TINY, 50)) {
            c.put(1, "a", "1");
            int leader = c.awaitLeader();
            RaftNode old = c.members.get(leader).raft;
            c.ids.stream().filter(i -> i != leader).forEach(c::isolate);

            CompletableFuture<Void> write = old.propose(SimCluster.put(1, 2, "a", "lost"));
            CompletableFuture<Void> read = old.readBarrier();
            ExecutionException e = assertThrows(ExecutionException.class, () -> write.get(10, TimeUnit.SECONDS));
            assertTrue(e.getCause() instanceof NotLeaderException);
            assertThrows(ExecutionException.class, () -> read.get(10, TimeUnit.SECONDS));
            SimCluster.await("the leader to step down", () -> !old.status().getRole().equals("LEADER"));

            c.heal();
            c.put(3, "b", "2");
            assertEquals("2", c.get("b"));
        }
    }

    @Test
    void staleLeaderIsReplacedAndItsUncommittedEntriesDiscarded() throws Exception {
        try (SimCluster c = new SimCluster(tmp, 5, TINY, 50)) {
            c.put(1, "a", "before");
            int old = c.awaitLeader();
            c.isolate(old);
            CompletableFuture<Void> orphan =
                    c.members.get(old).raft.propose(SimCluster.put(2, 1, "a", "never committed"));
            SimCluster.await("a new leader", () -> c.leader() != 0 && c.leader() != old);
            c.put(2, "a", "after");
            c.heal();
            assertThrows(ExecutionException.class, () -> orphan.get(10, TimeUnit.SECONDS));
            c.awaitConverged();
            for (SimCluster.Member m : c.members.values()) {
                assertEquals("after", SimCluster.local(m, "a"));
            }
        }
    }

    @Test
    void aReturningNodeDoesNotDisturbTheLeader() throws Exception {
        try (SimCluster c = new SimCluster(tmp, 3, TINY, 50)) {
            c.put(1, "a", "1");
            int leader = c.awaitLeader();
            long term = c.members.get(leader).raft.status().getTerm();
            int away = leader % 3 + 1;
            c.isolate(away);
            SimCluster.sleep(1500); // long enough for several election attempts
            c.heal();
            c.put(2, "b", "2");
            c.awaitConverged();
            assertEquals(term, c.members.get(away).raft.status().getTerm(), "pre-vote keeps the term stable");
            assertEquals(leader, c.leader());
        }
    }

    @Test
    void laggingFollowerCatchesUpFromASnapshot() throws Exception {
        try (SimCluster c = new SimCluster(tmp, 3, TINY, 10)) {
            c.put(1, "deleted-later", "x");
            int behind = c.awaitLeader() % 3 + 1;
            c.powerCut(behind);
            for (int i = 2; i <= 1500; i++) {
                c.put(i, "k" + i % 300, "v" + i + "-".repeat(60));
            }
            RaftNode leader = c.members.get(c.awaitLeader()).raft;
            assertTrue(leader.status().getFirstIndex() > 100, "the log should have been compacted");
            c.dropPercent = 10; // lose some chunks on the way
            c.start(behind);
            c.awaitConverged();
            SimCluster.Member m = c.members.get(behind);
            assertTrue(m.raft.status().getFirstIndex() > 100, "must have come from a snapshot");
            for (int i = 1201; i <= 1500; i++) {
                assertEquals("v" + i + "-".repeat(60), SimCluster.local(m, "k" + i % 300));
            }
            c.dropPercent = 0;
            c.powerCut(behind); // the installed snapshot must be durable too
            c.start(behind);
            c.awaitConverged();
            assertEquals("x", SimCluster.local(c.members.get(behind), "deleted-later"));
        }
    }

    @Test
    void recoversFullStateWhenEveryNodeLosesPower() throws Exception {
        try (SimCluster c = new SimCluster(tmp, 3, TINY, 20)) {
            for (int round = 0; round < 4; round++) {
                for (int i = 1; i <= 300; i++) {
                    c.put(round * 300L + i, "k" + i, "round" + round);
                }
                c.ids.forEach(c::powerCut);
                for (int id : c.ids) {
                    c.start(id);
                }
                for (int i = 1; i <= 300; i++) {
                    assertEquals("round" + round, c.get("k" + i));
                }
            }
        }
    }

    @Test
    void retriedWriteIsAppliedOnce() throws Exception {
        try (SimCluster c = new SimCluster(tmp, 3, TINY, 50)) {
            ByteString first = SimCluster.put(10, 1, "a", "mine");
            assertTrue(c.attempt(first, 10_000));
            assertTrue(c.attempt(SimCluster.put(20, 1, "a", "someone else's newer value"), 10_000));
            assertTrue(c.attempt(first, 10_000)); // the answer to the first attempt got lost, say
            assertEquals("someone else's newer value", c.get("a"));
        }
    }

    @Test
    void stoppedNodeFailsRequestsInsteadOfHanging() throws Exception {
        try (SimCluster c = new SimCluster(tmp, 1, TINY, 50)) {
            RaftNode n = c.members.get(c.awaitLeader()).raft;
            n.close();
            assertThrows(ExecutionException.class, () -> n.readBarrier().get(5, TimeUnit.SECONDS));
        }
    }

    @Test
    void everyRequestIsAnsweredWhenANodeLosesPower() throws Exception {
        try (SimCluster c = new SimCluster(tmp, 3, TINY, 50)) {
            for (int round = 0; round < 40; round++) {
                RaftNode n = c.members.get(1).raft;
                AtomicBoolean stop = new AtomicBoolean();
                List<CompletableFuture<?>> asked = new ArrayList<>();
                Thread caller = new Thread(() -> {
                    while (!stop.get() && asked.size() < 20_000) {
                        asked.add(n.onAppend(AppendRequest.newBuilder().setLeader(2).build()));
                        asked.add(n.readBarrier());
                    }
                });
                caller.start();
                SimCluster.sleep(2);
                c.powerCut(1);
                stop.set(true);
                caller.join();
                for (CompletableFuture<?> f : asked) {
                    f.handle((v, e) -> null).get(5, TimeUnit.SECONDS);
                }
                c.start(1);
            }
        }
    }

    /** Clients read and write a few keys while nodes crash, get cut off and lose messages. */
    @Test
    void historyIsLinearizableUnderFaults() throws Exception {
        Map<String, List<Op>> histories = new ConcurrentHashMap<>();
        try (SimCluster c = new SimCluster(tmp, 5, TINY, 20)) {
            c.awaitLeader();
            c.maxDelayMs = 3;
            c.dropPercent = 2;
            long end = System.nanoTime() + 15_000_000_000L;
            List<Thread> clients = new ArrayList<>();
            for (int id = 1; id <= 6; id++) {
                int client = id;
                Thread t = new Thread(() -> runClient(c, client, end, histories));
                clients.add(t);
                t.start();
            }
            Random random = new Random(3);
            while (System.nanoTime() < end) {
                SimCluster.sleep(300);
                int a = random.nextInt(5) + 1;
                int b = random.nextInt(3) == 0 ? a % 5 + 1 : c.leader(); // aim at the leader most of the time
                if (random.nextBoolean()) {
                    c.isolate(a);
                } else {
                    c.powerCut(a);
                }
                if (b != 0 && b != a) {
                    c.isolate(b);
                }
                SimCluster.sleep(700);
                c.heal();
                if (!c.members.containsKey(a)) {
                    c.start(a);
                }
            }
            for (Thread t : clients) {
                t.join();
            }
            c.dropPercent = 0;
            c.awaitConverged();
        }
        int total = histories.values().stream().mapToInt(List::size).sum();
        assertTrue(total > 300, "too few operations to mean anything: " + total);
        histories.forEach((key, ops) -> {
            List<Op> sorted = new ArrayList<>(ops);
            sorted.sort((x, y) -> Long.compare(x.start(), y.start()));
            assertTrue(Linearizability.check(sorted), () -> "not linearizable: " + key + " " + sorted);
        });
    }

    private static void runClient(SimCluster c, int client, long end, Map<String, List<Op>> histories) {
        Random random = new Random(client);
        for (int seq = 1; System.nanoTime() < end; seq++) {
            String key = "reg-" + random.nextInt(4);
            List<Op> history = histories.computeIfAbsent(key, k -> Collections.synchronizedList(new ArrayList<>()));
            long start = System.nanoTime();
            if (random.nextBoolean()) {
                String value = client + ":" + seq;
                boolean ok = c.attempt(SimCluster.put(client, seq, key, value), 3000);
                history.add(new Op(start, ok ? System.nanoTime() : Long.MAX_VALUE, true, value));
            } else {
                String value = c.get(key);
                history.add(new Op(start, System.nanoTime(), false, value));
            }
        }
    }

    @Test
    void theLinearizabilityCheckerCatchesStaleReads() {
        Op w1 = new Op(0, 10, true, "1");
        Op w2 = new Op(20, 30, true, "2");
        assertTrue(Linearizability.check(List.of(w1, w2, new Op(25, 40, false, "1"))));
        assertFalse(Linearizability.check(List.of(w1, w2, new Op(35, 40, false, "1"))));
        assertFalse(Linearizability.check(List.of(w1, new Op(11, 12, false, null))));
        Op unknown = new Op(20, Long.MAX_VALUE, true, "2");
        assertTrue(Linearizability.check(List.of(w1, unknown, new Op(35, 40, false, "1"))));
        assertFalse(Linearizability.check(
                List.of(w1, unknown, new Op(35, 40, false, "2"), new Op(41, 42, false, "1"))));
    }
}
