package dev.kvstore.tools;

import dev.kvstore.client.KvClient;
import dev.kvstore.proto.GroupStatus;
import dev.kvstore.server.Cluster;
import dev.kvstore.server.KvServer;
import dev.kvstore.server.ServerOptions;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.logging.Level;
import java.util.logging.Logger;

/** Command-line entry point. */
public final class Main {
    private static final String USAGE = """
            usage: kvstore <command> [options]

              server --id N --data DIR     run one node
              put KEY VALUE | get KEY | delete KEY
              status                       show every node's view of every shard
              bench                        measure throughput and latency, options in the README
              chaos                        kill -9 nodes under load and check that no write is lost

            options (or environment variables KV_CLUSTER, KV_SHARDS, KV_ID, ...):
              --cluster 1=host:port,2=...  all nodes (default: five on localhost:7001-7005)
              --shards N                   number of Raft groups (default 3)
              --fsync true|false           sync the log before acknowledging (default true)
            """;

    static final String LOCAL_CLUSTER =
            "1=localhost:7001,2=localhost:7002,3=localhost:7003,4=localhost:7004,5=localhost:7005";

    private static final Logger GRPC_LOG = Logger.getLogger("io.grpc"); // a field, or the setting could be collected

    private Main() {}

    public static void main(String[] args) throws Exception {
        GRPC_LOG.setLevel(Level.SEVERE); // it prints a stack trace whenever a node is down
        int code;
        try {
            code = run(args);
        } catch (IllegalArgumentException e) {
            System.err.println("error: " + e.getMessage() + "\n\n" + USAGE);
            code = 2;
        }
        System.exit(code);
    }

    static int run(String[] argv) throws Exception {
        if (argv.length == 0) {
            throw new IllegalArgumentException("no command given");
        }
        Args args = new Args(argv, 1);
        Cluster cluster = Cluster.parse(args.get("cluster", LOCAL_CLUSTER), args.getInt("shards", 3));
        switch (argv[0]) {
            case "server" -> {
                return serve(args, cluster);
            }
            case "bench" -> {
                return Bench.run(args, cluster);
            }
            case "chaos" -> {
                return Chaos.run(args, cluster);
            }
            case "put", "get", "delete", "status" -> {
                try (KvClient client = new KvClient(cluster, Duration.ofSeconds(10))) {
                    return clientCommand(argv[0], args, cluster, client);
                }
            }
            default -> throw new IllegalArgumentException("unknown command " + argv[0]);
        }
    }

    private static int serve(Args args, Cluster cluster) throws Exception {
        int id = args.getInt("id", 0);
        if (!cluster.nodes().containsKey(id)) {
            throw new IllegalArgumentException("--id must be one of " + cluster.nodes().keySet());
        }
        ServerOptions d = ServerOptions.DEFAULT;
        ServerOptions options = new ServerOptions(d.storage(), d.walSegmentBytes(),
                Boolean.parseBoolean(args.get("fsync", "true")), d.raft());
        // Fail-stop: a node that hit an I/O error must not keep answering. Docker restarts it.
        KvServer server = new KvServer(id, cluster, Path.of(args.get("data", null)), options,
                t -> Runtime.getRuntime().halt(1));
        Runtime.getRuntime().addShutdownHook(new Thread(server::close));
        System.out.println("node " + id + " listening on port " + cluster.port(id));
        server.awaitTermination();
        return 0;
    }

    private static int clientCommand(String command, Args args, Cluster cluster, KvClient client) {
        int expected = switch (command) {
            case "put" -> 2;
            case "status" -> 0;
            default -> 1;
        };
        if (args.positional.size() != expected) {
            throw new IllegalArgumentException(command + " takes " + expected + " argument(s)");
        }
        if (command.equals("status")) {
            printStatus(cluster, client);
            return 0;
        }
        byte[] key = args.positional.get(0).getBytes(StandardCharsets.UTF_8);
        switch (command) {
            case "put" -> client.put(key, args.positional.get(1).getBytes(StandardCharsets.UTF_8));
            case "delete" -> client.delete(key);
            default -> {
                byte[] value = client.get(key);
                if (value == null) {
                    System.err.println("not found");
                    return 1;
                }
                System.out.println(new String(value, StandardCharsets.UTF_8));
                return 0;
            }
        }
        System.out.println("OK");
        return 0;
    }

    private static void printStatus(Cluster cluster, KvClient client) {
        System.out.printf("%-5s %-6s %-10s %6s %7s %10s %10s%n",
                "node", "shard", "role", "term", "leader", "commit", "applied");
        for (int node : cluster.nodes().keySet()) {
            try {
                for (GroupStatus g : client.status(node).getGroupsList()) {
                    System.out.printf("%-5d %-6d %-10s %6d %7d %10d %10d%n", node, g.getGroup(), g.getRole(),
                            g.getTerm(), g.getLeader(), g.getCommitIndex(), g.getAppliedIndex());
                }
            } catch (io.grpc.StatusRuntimeException e) {
                System.out.printf("%-5d unreachable%n", node);
            }
        }
    }
}
