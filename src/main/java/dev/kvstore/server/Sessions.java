package dev.kvstore.server;

import java.nio.ByteBuffer;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.TreeSet;

/**
 * Remembers which writes of each client have been applied, so a write that a client retries after
 * losing the answer is not applied a second time over someone else's newer value.
 *
 * <p>Replicas must agree on this state, so it changes only as log entries are applied. That
 * includes dropping the least recently active client once there are too many.
 */
final class Sessions {
    static final int MAX_CLIENTS = 10_000;

    static final class Session {
        private long ackedBelow; // the client never retries anything below this
        private final TreeSet<Long> applied = new TreeSet<>();

        boolean firstTime(long seq) {
            return seq >= ackedBelow && applied.add(seq);
        }
    }

    private final LinkedHashMap<Long, Session> clients = new LinkedHashMap<>(16, 0.75f, true);

    Session touch(long clientId, long ackedBelow) {
        Session s = clients.computeIfAbsent(clientId, id -> new Session());
        if (ackedBelow > s.ackedBelow) {
            s.ackedBelow = ackedBelow;
            s.applied.headSet(ackedBelow).clear();
        }
        if (clients.size() > MAX_CLIENTS) {
            clients.remove(clients.keySet().iterator().next());
        }
        return s;
    }

    byte[] encode() {
        int longs = clients.values().stream().mapToInt(s -> 3 + s.applied.size()).sum();
        ByteBuffer out = ByteBuffer.allocate(8 * longs);
        for (Map.Entry<Long, Session> e : clients.entrySet()) { // least recent first; decode() keeps that order
            out.putLong(e.getKey()).putLong(e.getValue().ackedBelow).putLong(e.getValue().applied.size());
            e.getValue().applied.forEach(out::putLong);
        }
        return out.array();
    }

    static Sessions decode(byte[] data) {
        Sessions result = new Sessions();
        ByteBuffer in = ByteBuffer.wrap(data);
        while (in.hasRemaining()) {
            Session s = result.touch(in.getLong(), in.getLong());
            for (long n = in.getLong(); n > 0; n--) {
                s.applied.add(in.getLong());
            }
        }
        return result;
    }
}
