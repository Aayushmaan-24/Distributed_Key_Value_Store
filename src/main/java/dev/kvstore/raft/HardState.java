package dev.kvstore.raft;

import dev.kvstore.util.Files2;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;

/** Current term and vote. Raft is only safe if these survive a crash, so every change is synced. */
final class HardState {
    private final Path file;
    private long term;
    private int votedFor; // 0 = nobody

    HardState(Path file) throws IOException {
        this.file = file;
        Files.createDirectories(file.getParent());
        ByteBuffer in = Files2.readChecked(file);
        if (in != null) {
            term = in.getLong();
            votedFor = in.getInt();
        }
    }

    long term() {
        return term;
    }

    int votedFor() {
        return votedFor;
    }

    void update(long newTerm, int newVote) throws IOException {
        if (newTerm != term || newVote != votedFor) {
            Files2.writeAtomically(file, ByteBuffer.allocate(12).putLong(newTerm).putInt(newVote).array());
            term = newTerm;
            votedFor = newVote;
        }
    }
}
