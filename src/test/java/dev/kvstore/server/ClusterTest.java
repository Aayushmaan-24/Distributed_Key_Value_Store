package dev.kvstore.server;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import dev.kvstore.client.KvClient;
import dev.kvstore.proto.GroupStatus;
import dev.kvstore.proto.RaftServiceGrpc;
import dev.kvstore.proto.VoteRequest;
import dev.kvstore.storage.LsmStore;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.io.IOException;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.function.UnaryOperator;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/** Five real servers talking gRPC over localhost. */
@Timeout(180)
class ClusterTest {
    private static final ServerOptions OPTIONS = new ServerOptions(
            new LsmStore.Options(64 << 10, 4, 1 << 20, 256 << 10), 256 << 10, true, UnaryOperator.identity());

    @TempDir
    Path tmp;

    private Cluster cluster;
    private final Map<Integer, KvServer> servers = new HashMap<>();
    private KvClient client;

    @BeforeEach
    void startCluster() throws IOException {
        List<ServerSocket> sockets = new ArrayList<>();
        Map<Integer, String> nodes = new TreeMap<>();
        for (int id = 1; id <= 5; id++) {
            ServerSocket s = new ServerSocket(0);
            sockets.add(s);
            nodes.put(id, "localhost:" + s.getLocalPort());
        }
        for (ServerSocket s : sockets) {
            s.close();
        }
        cluster = new Cluster(nodes, 3);
        for (int id : nodes.keySet()) {
            start(id);
        }
        client = new KvClient(cluster, Duration.ofSeconds(30));
    }

    private void start(int id) throws IOException {
        servers.put(id, new KvServer(id, cluster, tmp.resolve("n" + id), OPTIONS, t -> {}));
    }

    @AfterEach
    void stopCluster() {
        client.close();
        servers.values().forEach(KvServer::close);
    }

    private static byte[] b(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    private void putAll(int from, int to, String value) {
        List<CompletableFuture<Void>> all = new ArrayList<>();
        for (int i = from; i < to; i++) {
            all.add(client.putAsync(b("key-" + i), b(value + i)));
        }
        CompletableFuture.allOf(all.toArray(CompletableFuture[]::new)).join();
    }

    private void checkAll(int from, int to, String value) {
        List<CompletableFuture<byte[]>> all = new ArrayList<>();
        for (int i = from; i < to; i++) {
            all.add(client.getAsync(b("key-" + i)));
        }
        for (int i = from; i < to; i++) {
            assertArrayEquals(b(value + i), all.get(i - from).join());
        }
    }

    private List<Integer> nodesByLeaderships() {
        Map<Integer, Long> led = new HashMap<>();
        for (int id : servers.keySet()) {
            led.put(id, client.status(id).getGroupsList().stream()
                    .map(GroupStatus::getRole).filter("LEADER"::equals).count());
        }
        return led.keySet().stream().sorted(Comparator.comparing(led::get).reversed()).toList();
    }

    @Test
    void basicOperations() {
        assertNull(client.get(b("a")));
        client.put(b("a"), b("1"));
        client.put(b("b"), b(""));
        assertArrayEquals(b("1"), client.get(b("a")));
        assertArrayEquals(b(""), client.get(b("b")));
        client.delete(b("a"));
        assertNull(client.get(b("a")));
    }

    @Test
    void losesNothingWhenTwoNodesFailAtOnce() throws IOException {
        putAll(0, 5000, "x");
        List<Integer> victims = nodesByLeaderships().subList(0, 2);
        List<CompletableFuture<Void>> during = new ArrayList<>();
        for (int i = 5000; i < 7000; i++) {
            during.add(client.putAsync(b("key-" + i), b("x" + i)));
        }
        victims.parallelStream().forEach(v -> servers.get(v).close());
        victims.forEach(servers::remove);
        CompletableFuture.allOf(during.toArray(CompletableFuture[]::new)).join();
        checkAll(0, 7000, "x");
        putAll(0, 2000, "y");

        for (int v : victims) {
            start(v);
        }
        checkAll(0, 2000, "y");
        checkAll(2000, 7000, "x");
    }

    @Test
    void wholeClusterRestartKeepsEverything() throws IOException {
        putAll(0, 3000, "x");
        servers.values().forEach(KvServer::close);
        for (int id : cluster.nodes().keySet()) {
            start(id);
        }
        checkAll(0, 3000, "x");
    }

    @Test
    void rejectsBadRequests() {
        assertThrows(IllegalArgumentException.class, () -> client.put(b(""), b("x")));
        assertThrows(IllegalArgumentException.class,
                () -> client.put(new byte[KvServer.MAX_KEY_BYTES + 1], b("x")));
        try (KvClient misconfigured = new KvClient(new Cluster(cluster.nodes(), 2), Duration.ofSeconds(5));
             KvClient tooMany = new KvClient(new Cluster(cluster.nodes(), 40), Duration.ofSeconds(5))) {
            assertThrows(IllegalArgumentException.class, () -> writeSeveral(misconfigured));
            assertThrows(IllegalArgumentException.class, () -> writeSeveral(tooMany));
        }
    }

    private static void writeSeveral(KvClient c) {
        for (int i = 0; i < 100; i++) {
            c.put(b("k" + i), b("v"));
        }
    }

    /** As when restarted containers swap addresses. */
    @Test
    void refusesMessagesMeantForAnotherNode() {
        VoteRequest forNode2 = VoteRequest.newBuilder().setTerm(1000).setCandidate(3).setLastLogTerm(1000)
                .setTo(2).build();
        try (Link toNode1 = new Link(cluster.nodes().get(1)); Link toNode2 = new Link(cluster.nodes().get(2))) {
            StatusRuntimeException e = assertThrows(StatusRuntimeException.class,
                    () -> RaftServiceGrpc.newBlockingStub(toNode1.channel()).requestVote(forNode2));
            assertEquals(Status.Code.FAILED_PRECONDITION, e.getStatus().getCode());
            assertTrue(RaftServiceGrpc.newBlockingStub(toNode2.channel()).requestVote(forNode2).getGranted());
        }
    }

    /** Two nodes trade addresses and the others are never told: no data may be lost. */
    @Test
    void keepsWorkingWhenTwoNodesSwapAddresses() throws IOException {
        putAll(0, 500, "x");
        Map<Integer, String> swapped = new TreeMap<>(cluster.nodes());
        swapped.put(1, cluster.nodes().get(2));
        swapped.put(2, cluster.nodes().get(1));
        servers.remove(1).close();
        servers.remove(2).close();
        for (int id : List.of(1, 2)) {
            servers.put(id, new KvServer(id, new Cluster(swapped, 3), tmp.resolve("n" + id), OPTIONS, t -> {}));
        }
        putAll(500, 1000, "x"); // nodes 3 to 5 reach the wrong one of the two, so they work as a bare majority
        checkAll(0, 1000, "x");
    }

    @Test
    void timesOutWithoutAMajority() {
        client.put(b("a"), b("1"));
        for (int id : List.of(1, 2, 3)) {
            servers.remove(id).close();
        }
        try (KvClient impatient = new KvClient(cluster, Duration.ofSeconds(3))) {
            assertThrows(KvClient.KvTimeoutException.class, () -> impatient.put(b("a"), b("2")));
            assertThrows(KvClient.KvTimeoutException.class, () -> impatient.get(b("a")));
        }
    }

    @Test
    void closingTheClientFailsWhatIsPending() {
        servers.values().forEach(KvServer::close);
        KvClient c = new KvClient(cluster, Duration.ofSeconds(60));
        CompletableFuture<Void> pending = c.putAsync(b("a"), b("1"));
        c.close();
        assertThrows(Exception.class, pending::join);
        assertTrue(pending.isCompletedExceptionally());
    }

    @Test
    void parsesClusterSpecs() {
        Cluster c = Cluster.parse("2=b:20, 1=a:10", 4);
        assertEquals(Map.of(1, "a:10", 2, "b:20"), c.nodes());
        assertEquals(20, c.port(2));
        for (String bad : List.of("", "1", "1=a", "1=a:1,1=b:2", "0=a:1", "x=a:1")) {
            assertThrows(IllegalArgumentException.class, () -> Cluster.parse(bad, 1), bad);
        }
        assertThrows(IllegalArgumentException.class, () -> Cluster.parse("1=a:1", 0));
    }
}
