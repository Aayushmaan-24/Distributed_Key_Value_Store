package dev.kvstore.util;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import java.util.zip.CRC32C;

/** Crash-safe file helpers. */
public final class Files2 {
    private Files2() {}

    public static int crc(byte[] data, int off, int len) {
        CRC32C crc = new CRC32C();
        crc.update(data, off, len);
        return (int) crc.getValue();
    }

    public static void writeFully(FileChannel ch, ByteBuffer buf) throws IOException {
        while (buf.hasRemaining()) {
            ch.write(buf);
        }
    }

    public static byte[] readFully(FileChannel ch, long pos, int len) throws IOException {
        ByteBuffer buf = ByteBuffer.allocate(len);
        while (buf.hasRemaining()) {
            int n = ch.read(buf, pos + buf.position());
            if (n < 0) {
                throw new IOException("unexpected end of file at " + (pos + buf.position()));
            }
        }
        return buf.array();
    }

    /** Makes creations, renames and deletions inside a directory durable. */
    public static void syncDir(Path dir) throws IOException {
        if (System.getProperty("os.name").startsWith("Windows")) {
            return; // directories cannot be opened there
        }
        try (FileChannel ch = FileChannel.open(dir, StandardOpenOption.READ)) {
            ch.force(true);
        }
    }

    /** Replaces a file so that a crash leaves either the old or the new content, never a mix. A CRC is appended. */
    public static void writeAtomically(Path file, byte[] body) throws IOException {
        Path tmp = file.resolveSibling(file.getFileName() + ".tmp");
        try (FileChannel ch = FileChannel.open(tmp, StandardOpenOption.CREATE, StandardOpenOption.WRITE,
                StandardOpenOption.TRUNCATE_EXISTING)) {
            ByteBuffer buf = ByteBuffer.allocate(body.length + 4);
            buf.put(body).putInt(crc(body, 0, body.length)).flip();
            writeFully(ch, buf);
            ch.force(true);
        }
        Files.move(tmp, file, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        syncDir(file.getParent());
    }

    /** Reads a file written by {@link #writeAtomically}; null if it does not exist. */
    public static ByteBuffer readChecked(Path file) throws IOException {
        if (!Files.exists(file)) {
            return null;
        }
        byte[] all = Files.readAllBytes(file);
        int len = all.length - 4;
        if (len < 0 || ByteBuffer.wrap(all, len, 4).getInt() != crc(all, 0, len)) {
            throw new IOException("checksum mismatch in " + file);
        }
        return ByteBuffer.wrap(all, 0, len);
    }

    public static List<Path> list(Path dir, String suffix) throws IOException {
        try (Stream<Path> s = Files.list(dir)) {
            return s.filter(p -> p.getFileName().toString().endsWith(suffix)).sorted().collect(Collectors.toList());
        }
    }

    public static void deleteQuietly(Path p) {
        try {
            Files.deleteIfExists(p);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
