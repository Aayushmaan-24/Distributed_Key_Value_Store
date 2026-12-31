package dev.kvstore.tools;

import dev.kvstore.client.KvClient;
import dev.kvstore.proto.GroupStatus;
import dev.kvstore.server.Cluster;
import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Runs a local cluster as separate processes, kills nodes with SIGKILL while clients write, and
 * checks every acknowledged write afterwards. Exit code 0 means nothing was lost.
 */
final class Chaos {
    private static final int WRITERS = 64;
    private static final int KEYS_PER_WRITER = 200;

    private final Cluster cluster;
    private final Path dir;
    private final Map<Integer, Process> nodes = new HashMap<>();
    private final long[] acked = new long[WRITERS * KEYS_PER_WRITER]; // newest acknowledged version of each key
    private final long[] attempted = new long[acked.length];
    private final AtomicLong writes = new AtomicLong();
    private final AtomicLong lastAck = new AtomicLong();
    private final AtomicLong longestGap = new AtomicLong();
    private volatile boolean writing;

    private Chaos(Cluster cluster, Path dir) {
        this.cluster = cluster;
        this.dir = dir;
    }

    static int run(Args args, Cluster cluster) throws Exception {
        Path dir = Files.createTempDirectory("kvstore-chaos");
        Chaos chaos = new Chaos(cluster, dir);
        try {
            return chaos.run(args.getInt("seconds", 5) * 1000L);
        } finally {
            chaos.nodes.values().forEach(Process::destroyForcibly);
            System.out.println("node logs and data are in " + dir);
        }
    }

    private int run(long phaseMs) throws Exception {
        int tolerated = (cluster.nodes().size() - 1) / 2;
        for (int id : cluster.nodes().keySet()) {
            start(id);
        }
        try (KvClient client = new KvClient(cluster, Duration.ofSeconds(30))) {
            client.put(bytes("ready"), bytes("yes"));
            System.out.println("cluster of " + cluster.nodes().size() + " is up");

            writing = true;
            lastAck.set(System.nanoTime());
            List<CompletableFuture<Void>> writers = new ArrayList<>();
            for (int w = 0; w < WRITERS; w++) {
                CompletableFuture<Void> done = new CompletableFuture<>();
                writers.add(done);
                write(client, w, 0, done);
            }
            Thread.sleep(phaseMs);

            List<Integer> victims = leadersFirst(client).subList(0, tolerated);
            longestGap.set(0);
            for (int v : victims) {
                nodes.get(v).destroyForcibly();
            }
            System.out.printf("killed nodes %s at the same moment, %,d writes acknowledged so far%n",
                    victims, writes.get());
            Thread.sleep(phaseMs);
            writing = false;
            CompletableFuture.allOf(writers.toArray(CompletableFuture[]::new)).join();
            System.out.printf("longest pause in acknowledgements: %d ms%n", longestGap.get() / 1_000_000);
            long lost = verify(client, "with " + tolerated + " nodes down");

            for (int v : victims) {
                nodes.get(v).waitFor();
                start(v);
            }
            waitUntilCaughtUp(client);
            System.out.println("restarted nodes caught up");
            for (Process p : nodes.values()) {
                p.destroyForcibly();
            }
            for (int id : cluster.nodes().keySet()) {
                nodes.get(id).waitFor();
                start(id);
            }
            lost += verify(client, "after killing and restarting all nodes");
            System.out.println(lost == 0 ? "PASS: no acknowledged write was lost" : "FAIL: lost " + lost);
            return lost == 0 ? 0 : 1;
        }
    }

    private void start(int id) throws IOException {
        List<String> command = new ArrayList<>();
        command.add(ProcessHandle.current().info().command().orElse("java"));
        command.addAll(ManagementFactory.getRuntimeMXBean().getInputArguments()); // same heap and GC flags
        command.addAll(List.of("-cp",
                System.getProperty("java.class.path"), Main.class.getName(), "server",
                "--id", "" + id, "--data", dir.resolve("node-" + id).toString(),
                "--shards", "" + cluster.shards(), "--cluster"));
        List<String> spec = new ArrayList<>();
        cluster.nodes().forEach((n, address) -> spec.add(n + "=" + address));
        command.add(String.join(",", spec));
        nodes.put(id, new ProcessBuilder(command).redirectErrorStream(true)
                .redirectOutput(ProcessBuilder.Redirect.appendTo(dir.resolve("node-" + id + ".log").toFile()))
                .start());
    }

    /** Each writer owns its keys and overwrites them in turn, one write at a time. */
    private void write(KvClient client, int writer, int n, CompletableFuture<Void> done) {
        if (!writing) {
            done.complete(null);
            return;
        }
        int key = writer * KEYS_PER_WRITER + n % KEYS_PER_WRITER;
        long version = ++attempted[key];
        client.putAsync(bytes("chaos-" + key), bytes(Long.toString(version))).whenComplete((v, e) -> {
            if (e == null) {
                acked[key] = version;
                writes.incrementAndGet();
                long now = System.nanoTime();
                long gap = now - lastAck.getAndSet(now);
                longestGap.accumulateAndGet(gap, Math::max);
            }
            write(client, writer, n + 1, done);
        });
    }

    private long verify(KvClient client, String when) {
        long lost = 0;
        long checked = 0;
        List<CompletableFuture<byte[]>> reads = new ArrayList<>();
        for (int key = 0; key < acked.length; key++) {
            reads.add(client.getAsync(bytes("chaos-" + key)));
        }
        for (int key = 0; key < acked.length; key++) {
            byte[] value = reads.get(key).join();
            if (acked[key] == 0) {
                continue;
            }
            checked++;
            long version = value == null ? 0 : Long.parseLong(new String(value, StandardCharsets.UTF_8));
            if (version < acked[key] || version > attempted[key]) {
                lost++;
                System.out.printf("key %d: acknowledged version %d, found %d%n", key, acked[key], version);
            }
        }
        System.out.printf("%s: checked %,d keys holding the latest of %,d acknowledged writes, %d wrong%n",
                when, checked, writes.get(), lost);
        return lost;
    }

    /** Killing leaders is the hardest case, so they go first. */
    private List<Integer> leadersFirst(KvClient client) {
        Set<Integer> order = new LinkedHashSet<>();
        for (int id : cluster.nodes().keySet()) {
            for (GroupStatus g : client.status(id).getGroupsList()) {
                if (g.getRole().equals("LEADER")) {
                    order.add(id);
                }
            }
        }
        order.addAll(cluster.nodes().keySet());
        return new ArrayList<>(order);
    }

    private void waitUntilCaughtUp(KvClient client) throws InterruptedException {
        long deadline = System.nanoTime() + 60_000_000_000L;
        while (System.nanoTime() < deadline) {
            Map<Integer, Set<Long>> applied = new HashMap<>();
            int answers = 0;
            for (int id : cluster.nodes().keySet()) {
                try {
                    for (GroupStatus g : client.status(id).getGroupsList()) {
                        applied.computeIfAbsent(g.getGroup(), k -> new LinkedHashSet<>()).add(g.getAppliedIndex());
                    }
                    answers++;
                } catch (io.grpc.StatusRuntimeException e) {
                    // still starting
                }
            }
            if (answers == cluster.nodes().size() && applied.values().stream().allMatch(s -> s.size() == 1)) {
                return;
            }
            Thread.sleep(200);
        }
        throw new IllegalStateException("nodes did not catch up within a minute");
    }

    private static byte[] bytes(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }
}
