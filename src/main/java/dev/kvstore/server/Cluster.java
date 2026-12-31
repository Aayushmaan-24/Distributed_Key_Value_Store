package dev.kvstore.server;

import java.util.Collections;
import java.util.Map;
import java.util.TreeMap;

/**
 * The fixed layout that every node and client must agree on.
 *
 * @param nodes node id to host:port
 * @param shards number of Raft groups; each one is replicated to every node
 */
public record Cluster(Map<Integer, String> nodes, int shards) {
    public Cluster {
        nodes = Collections.unmodifiableMap(new TreeMap<>(nodes));
        if (nodes.isEmpty() || nodes.containsKey(0) || shards < 1) {
            throw new IllegalArgumentException("need at least one node with a non-zero id, and one shard");
        }
    }

    /** Parses "1=host:port,2=host:port". */
    public static Cluster parse(String spec, int shards) {
        Map<Integer, String> nodes = new TreeMap<>();
        for (String part : spec.split(",")) {
            String[] kv = part.trim().split("=", 2);
            if (kv.length != 2 || !kv[1].contains(":") || nodes.put(Integer.parseInt(kv[0]), kv[1]) != null) {
                throw new IllegalArgumentException("bad or repeated node '" + part + "', expected id=host:port");
            }
        }
        return new Cluster(nodes, shards);
    }

    public int port(int node) {
        String address = nodes.get(node);
        return Integer.parseInt(address.substring(address.lastIndexOf(':') + 1));
    }
}
