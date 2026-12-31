package dev.kvstore.shard;

import dev.kvstore.util.Hashing;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.TreeMap;

/**
 * Maps keys to shards. Each shard owns many points on a 64-bit ring, so load is even and
 * adding or removing a shard only moves the keys next to its own points.
 */
public final class ConsistentHashRing {
    public static final int DEFAULT_VIRTUAL_NODES = 256;

    private final TreeMap<Long, Integer> ring = new TreeMap<>();
    private final int virtualNodes;

    public ConsistentHashRing(int virtualNodes) {
        this.virtualNodes = virtualNodes;
    }

    public static ConsistentHashRing ofShards(int shards) {
        ConsistentHashRing r = new ConsistentHashRing(DEFAULT_VIRTUAL_NODES);
        for (int i = 0; i < shards; i++) {
            r.add(i);
        }
        return r;
    }

    public void add(int shard) {
        for (int v = 0; v < virtualNodes; v++) {
            ring.put(point(shard, v), shard);
        }
    }

    public void remove(int shard) {
        ring.values().removeIf(s -> s == shard);
    }

    public int shardFor(byte[] key) {
        if (ring.isEmpty()) {
            throw new IllegalStateException("ring is empty");
        }
        Map.Entry<Long, Integer> e = ring.ceilingEntry(Hashing.hash64(key));
        return (e != null ? e : ring.firstEntry()).getValue();
    }

    private static long point(int shard, int v) {
        return Hashing.hash64(("shard-" + shard + "#" + v).getBytes(StandardCharsets.UTF_8));
    }
}
