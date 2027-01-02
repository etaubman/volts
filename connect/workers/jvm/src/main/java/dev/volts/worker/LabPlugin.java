package dev.volts.worker;

import java.nio.file.*;
import java.nio.channels.FileChannel;
import java.nio.ByteBuffer;
import java.util.Arrays;

/** Durable synthetic counterparty. A single immutable file per original ID. */
public final class LabPlugin implements WorkerPlugin {
    private final Path root = Path.of(System.getProperty("lab.output", "effects"));

    public String name() { return "fixture"; }
    public boolean idempotent() { return true; }
    public void beforeCredit() {
        if (Boolean.getBoolean("lab.waitBeforeCredit")) {
            try {
                Files.createDirectories(root);
                Files.createFile(root.resolve("hold"));
                Thread.sleep(30000);
            } catch (Exception e) {
                throw new IllegalStateException("fixture interrupted");
            }
        }
    }

    public boolean apply(String id, byte[] bytes) throws Exception {
        if (!id.matches("id-[0-9]+")) return false;
        Files.createDirectories(root);
        Path dest = root.resolve(id);
        Path tmp = Files.createTempFile(root, "intent-", ".tmp");
        try {
            try (FileChannel channel = FileChannel.open(tmp, StandardOpenOption.WRITE)) {
                ByteBuffer buffer = ByteBuffer.wrap(bytes);
                while (buffer.hasRemaining()) channel.write(buffer);
                channel.force(true);
            }
            try {
                Files.createLink(dest, tmp);
            } catch (FileAlreadyExistsException existing) {
                if (!Arrays.equals(bytes, Files.readAllBytes(dest))) return false;
            }
            try (FileChannel dir = FileChannel.open(root, StandardOpenOption.READ)) {
                dir.force(true);
            }
            if (id.equals(System.getProperty("lab.hold"))) {
                Files.createFile(root.resolve("hold"));
                if (Boolean.getBoolean("lab.throttle")) {
                    System.out.write(new byte[4 * 1024 * 1024]);
                } else {
                    Thread.sleep(30000);
                }
            }
            return true;
        } finally {
            Files.deleteIfExists(tmp);
        }
    }

    public void checkpoint(long through) throws Exception {
        if (through == Long.getLong("lab.holdCheckpoint", -1L)) {
            Files.createFile(root.resolve("hold"));
            Thread.sleep(30000);
        }
        Path tmp = Files.createTempFile(root, "checkpoint-", ".tmp");
        Files.writeString(tmp, Long.toString(through), StandardOpenOption.WRITE, StandardOpenOption.SYNC);
        Files.move(tmp, root.resolve("checkpoint"), StandardCopyOption.ATOMIC_MOVE,
                StandardCopyOption.REPLACE_EXISTING);
        try (FileChannel dir = FileChannel.open(root, StandardOpenOption.READ)) {
            dir.force(true);
        }
    }
}
