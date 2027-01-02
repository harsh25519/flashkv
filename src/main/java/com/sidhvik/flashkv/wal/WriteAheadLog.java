package com.sidhvik.flashkv.wal;

import com.sidhvik.flashkv.core.Entry;
import com.sidhvik.flashkv.core.FileSync;

import java.io.*;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.function.BiConsumer;
import java.util.zip.CRC32;

/**
 * Write-ahead log: every mutation is appended here before it touches the
 * memtable, so a crash never loses acknowledged writes — on restart the log
 * is replayed to rebuild the memtable.
 *
 * Record layout: [payloadLen:int][crc32:int][payload]
 * Payload layout: [keyLen:int][keyBytes][valueLen:int][valueBytes]
 * where valueLen == -1 encodes a tombstone (delete).
 *
 * The CRC lets replay detect a torn write at the tail (crash mid-append) and
 * stop cleanly instead of reading garbage.
 */
public final class WriteAheadLog implements Closeable {

    private static final int MAX_SANE_RECORD_BYTES = 64 * 1024 * 1024;
    private static final int BATCH_MARKER = -1;

    private final Path path;
    private final boolean syncOnWrite;
    private FileOutputStream fileOut;
    private DataOutputStream out;
    private long sizeBytes;
    private boolean appendFailed;

    public WriteAheadLog(Path path) throws IOException {
        this(path, false);
    }

    public WriteAheadLog(Path path, boolean syncOnWrite) throws IOException {
        this.path = path;
        this.syncOnWrite = syncOnWrite;
        openForAppend();
    }

    /** Append one mutation. A null value records a tombstone. */
    public void append(String key, byte[] value) throws IOException {
        if (appendFailed) {
            throw new IOException("WAL unavailable after a previous write or rotation failure. "
                    + "Call engine.flush() after resolving the storage error.");
        }
        byte[] keyBytes = key.getBytes(StandardCharsets.UTF_8);
        long payloadSize = 2L * Integer.BYTES + keyBytes.length + (value == null ? 0 : value.length);
        if (payloadSize > MAX_SANE_RECORD_BYTES) {
            throw new IllegalArgumentException("WAL payload exceeds the limit of "
                    + MAX_SANE_RECORD_BYTES + " bytes");
        }

        ByteArrayOutputStream payloadBuffer = new ByteArrayOutputStream((int) payloadSize);
        DataOutputStream payload = new DataOutputStream(payloadBuffer);
        payload.writeInt(keyBytes.length);
        payload.write(keyBytes);
        if (value == null) {
            payload.writeInt(-1);
        } else {
            payload.writeInt(value.length);
            payload.write(value);
        }
        walWriter(payloadBuffer);
    }

    /** Append a batch of mutations. A null value records a tombstone. */
    public void appendBatch(List<Entry> operations) throws IOException {
        if (appendFailed) {
            throw new IOException("WAL unavailable after a previous write or rotation failure. "
                    + "Call engine.flush() after resolving the storage error.");
        }
        if (operations == null) {
            throw new IllegalArgumentException("operations must be non-null");
        }
        if (operations.isEmpty()) {
            return;
        }
        int batchSize = operations.size();

        ByteArrayOutputStream payloadBuffer = new ByteArrayOutputStream();
        DataOutputStream payload = new DataOutputStream(payloadBuffer);

        payload.writeInt(BATCH_MARKER);
        payload.writeInt(batchSize);

        for (Entry op : operations) {
            byte[] keyBytes = op.key().getBytes(StandardCharsets.UTF_8);

            payload.writeInt(keyBytes.length);
            payload.write(keyBytes);
            if (op.value() == null) {
                payload.writeInt(-1);
            } else {
                payload.writeInt(op.value().length);
                payload.write(op.value());
            }
        }
        walWriter(payloadBuffer);
    }

    /**
     * Helper method to write contents to wal files.
     */
    private void walWriter(ByteArrayOutputStream payloadBuffer) throws IOException {
        if (payloadBuffer.size() > MAX_SANE_RECORD_BYTES) {
            throw new IllegalArgumentException("WAL payload exceeds the limit of "
                    + MAX_SANE_RECORD_BYTES + " bytes");
        }
        byte[] bytes = payloadBuffer.toByteArray();

        CRC32 crc = new CRC32();
        crc.update(bytes);

        // Never acknowledge a later record behind a possibly incomplete write.
        appendFailed = true;
        out.writeInt(bytes.length);
        out.writeInt((int) crc.getValue());
        out.write(bytes);
        out.flush();
        sizeBytes += 2L * Integer.BYTES + bytes.length;
        if (syncOnWrite) {
            fileOut.getFD().sync();
        }
        appendFailed = false;
    }

    /**
     * Replay all intact records into the consumer, stopping at the first
     * torn or corrupt record. Returns the number of records replayed.
     */
    public static int replay(Path path, BiConsumer<String, byte[]> consumer) throws IOException {
        return replay(path, consumer, false).count();
    }

    /** Replay and remove any torn or corrupt tail before the engine opens the log for append. */
    public static void recover(Path path, BiConsumer<String, byte[]> consumer) throws IOException {
        recoverWithBackup(path, consumer);
    }

    /** Recover the log and return the copy made before truncation, or null for an intact log. */
    public static Path recoverWithBackup(Path path, BiConsumer<String, byte[]> consumer) throws IOException {
        return replay(path, consumer, true).backup();
    }

    private record ReplayResult(int count, Path backup) {}

    private static ReplayResult replay(Path path, BiConsumer<String, byte[]> consumer, boolean repair) throws IOException {
        if (Files.notExists(path)) {
            return new ReplayResult(0, null);
        }
        int replayed = 0;
        long fileSize = Files.size(path);
        long validBytes = 0;
        try (DataInputStream in = new DataInputStream(
                new BufferedInputStream(new FileInputStream(path.toFile())))) {
            while (true) {
                int length;
                try {
                    length = in.readInt();
                } catch (EOFException endOfLog) {
                    break;
                }
                if (length <= 0 || length > MAX_SANE_RECORD_BYTES
                        || length > fileSize - validBytes - 2L * Integer.BYTES) {
                    break;
                }
                int storedCrc;
                byte[] payload = new byte[length];
                try {
                    storedCrc = in.readInt();
                    in.readFully(payload);
                } catch (EOFException tornWrite) {
                    break;
                }
                CRC32 crc = new CRC32();
                crc.update(payload);
                if ((int) crc.getValue() != storedCrc) {
                    break;
                }

                DataInputStream record = new DataInputStream(new java.io.ByteArrayInputStream(payload));
                try {
                    int keyLen = record.readInt();
                    String key = null;
                    byte[] value = null;

                    if (keyLen == BATCH_MARKER) {
                        replayBatch(consumer, record);
                    } else if (keyLen >= 0) {
                        byte[] keyBytes = new byte[keyLen];
                        record.readFully(keyBytes);

                        key = new String(keyBytes, StandardCharsets.UTF_8);

                        int valueLength = record.readInt();

                        if (valueLength >= 0) {
                            value = new byte[valueLength];
                            record.readFully(value);
                        } else if (valueLength != -1) {
                            throw new IOException("Malformed record in WAL: negative value length " + valueLength);
                        }
                    } else {
                        throw new IOException("Malformed record in WAL: negative key length " + keyLen);
                    }

                    if (record.available() != 0) {
                        throw new IOException("Malformed WAL record: trailing bytes");
                    }

                    if (keyLen != BATCH_MARKER) {
                        consumer.accept(key, value);
                    }

                } catch (IOException malformedRecord) {
                    break;
                }
                replayed++;
                // Buffered reads can run ahead. Count only the length, CRC and payload we accepted.
                validBytes += 2L * Integer.BYTES + length;
            }
        }
        Path backup = null;
        if (repair && validBytes < Files.size(path)) {
            backup = copyDamagedLog(path);
            try (FileChannel channel = FileChannel.open(path, StandardOpenOption.WRITE)) {
                channel.truncate(validBytes);
            }
        }
        return new ReplayResult(replayed, backup);
    }

    private static Path copyDamagedLog(Path path) throws IOException {
        for (int number = 1; ; number++) {
            Path copy = path.resolveSibling(path.getFileName() + ".damaged-" + number);
            try {
                Files.copy(path, copy);
            } catch (FileAlreadyExistsException taken) {
                continue;
            }
            // Make the original bytes and the new directory entry durable before truncating.
            try (FileChannel channel = FileChannel.open(copy, StandardOpenOption.WRITE)) {
                channel.force(true);
            }
            FileSync.syncDirectory(copy.toAbsolutePath().getParent());
            return copy;
        }
    }

    private static void replayBatch(BiConsumer<String, byte[]> consumer, DataInputStream record) throws IOException {
        List<Entry> operations = new ArrayList<>();
        int operationLength = record.readInt();
        if (operationLength < 0) {
            throw new IOException("Malformed batch in WAL: negative operation length " + operationLength);
        }

        for(int i = 0; i < operationLength; i++) {
            int keyLength = record.readInt();
            if(keyLength < 0) {
                throw new IOException("Malformed record in WAL: negative key length " + keyLength);
            }
            byte[] keyBytes = new byte[keyLength];
            record.readFully(keyBytes);
            int valueLength = record.readInt();
            byte[] value;
            if(valueLength >= 0) {
                value = new byte[valueLength];
                record.readFully(value);
            }else if (valueLength == -1) {
                value = null;
            } else {
                throw new IOException("Malformed record in WAL: negative value length " + valueLength);
            }
            operations.add(new Entry(new String(keyBytes, StandardCharsets.UTF_8), value));
        }

        if (record.available() != 0) {
            throw new IOException("Malformed WAL batch: trailing bytes");
        }

        for(Entry entry : operations) {
            consumer.accept(entry.key(), entry.value());
        }
    }


    /**
     * Discard the log and start a fresh one. Called after the memtable it
     * covers has been durably flushed to an SSTable.
     */
    public void rotate() throws IOException {
        appendFailed = true;
        out.close();
        Files.deleteIfExists(path);
        openForAppend();
    }

    /** True when a failed write or rotation blocks further appends. */
    public boolean needsRotation() {
        return appendFailed;
    }

    public long sizeBytes() {
        return sizeBytes;
    }

    @Override
    public void close() throws IOException {
        out.close();
    }

    private void openForAppend() throws IOException {
        sizeBytes = Files.exists(path) ? Files.size(path) : 0L;
        fileOut = new FileOutputStream(path.toFile(), true);
        if (syncOnWrite) {
            // An existing WAL may have been created with sync disabled.
            try {
                FileSync.syncDirectory(path.toAbsolutePath().getParent());
            } catch (IOException e) {
                try {
                    fileOut.close();
                } catch (IOException closeFailure) {
                    e.addSuppressed(closeFailure);
                }
                throw e;
            }
        }
        out = new DataOutputStream(new BufferedOutputStream(fileOut));
        appendFailed = false;
    }
}
