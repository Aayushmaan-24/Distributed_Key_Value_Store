package dev.kvstore.raft;

import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;

/**
 * Decides whether a history of reads and writes on one register could have happened one at a time,
 * with each operation taking effect somewhere between its start and its end (Wing and Gong's search).
 */
final class Linearizability {
    /** One operation. {@code end == Long.MAX_VALUE} marks a write whose outcome is unknown. */
    record Op(long start, long end, boolean write, String value) {}

    private Linearizability() {}

    static boolean check(List<Op> history) {
        return search(history, new java.util.BitSet(), null, new HashSet<>());
    }

    private static boolean search(List<Op> ops, java.util.BitSet done, String state, Set<Object> failed) {
        long firstEnd = Long.MAX_VALUE;
        for (int i = done.nextClearBit(0); i < ops.size(); i = done.nextClearBit(i + 1)) {
            firstEnd = Math.min(firstEnd, ops.get(i).end());
        }
        if (firstEnd == Long.MAX_VALUE) {
            return true; // only writes with unknown outcomes are left, and they may never have happened
        }
        Object position = List.of(done.clone(), state == null ? "" : state);
        if (failed.contains(position)) {
            return false;
        }
        for (int i = done.nextClearBit(0); i < ops.size(); i = done.nextClearBit(i + 1)) {
            Op op = ops.get(i);
            if (op.start() > firstEnd || !op.write() && !Objects.equals(op.value(), state)) {
                continue;
            }
            done.set(i);
            boolean ok = search(ops, done, op.write() ? op.value() : state, failed);
            done.clear(i);
            if (ok) {
                return true;
            }
        }
        failed.add(position);
        return false;
    }
}
