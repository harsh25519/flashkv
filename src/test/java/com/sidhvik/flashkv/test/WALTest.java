package com.sidhvik.flashkv.test;

import com.sidhvik.flashkv.core.Entry;
import com.sidhvik.flashkv.wal.WriteAheadLog;

import java.io.FileOutputStream;
import java.io.IOException;
import java.io.SyncFailedException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static com.sidhvik.flashkv.test.Asserts.*;

public final class WALTest {

    public static void run() throws IOException {
        appendAndReplay();
        shouldRecoverCompleteBatch();
        shouldIgnoreTornBatchCompletely();
        shouldPreserveRecordsBeforeTornBatch();
        shouldReplayLegacyWalRecords();
        shouldReplayNormalWriteAfterBatch();
        tornTailDoesNotAllocatePayload();
        payloadSizeLimit();
        tornTailIsIgnored();
        damagedMiddleRecordStopsReplay();
        failedRecoveryLeavesLogAlone();
        rotateStartsFresh();
        sizeIncludesExistingLog();
        failedWriteBlocksFurtherAppends();
        failedBatchWriteBlocksFurtherAppends();
        syncOnWriteForcesAppends();
    }

    private static void shouldRecoverCompleteBatch() throws IOException {
        Path path = Files.createTempFile("flashkv-wal-batch", ".log");
        try {
            try (WriteAheadLog wal = new WriteAheadLog(path)) {
                wal.appendBatch(List.of(
                        new Entry("first", new byte[]{2}),
                        new Entry("deleted", null),
                        new Entry("last", new byte[]{3})));
            }

            List<String> operations = new ArrayList<>();
            int recordCount = WriteAheadLog.replay(path, (key, value) ->
                    operations.add(key + ":" + (value == null ? "delete" : value[0])));

            assertEquals(1, recordCount, "all batch operations are one WAL record");
            assertEquals(List.of("first:2", "deleted:delete", "last:3"),
                    operations, "complete batch operations replay in order with tombstone");
        } finally {
            Files.deleteIfExists(path);
        }
    }

    private static void shouldIgnoreTornBatchCompletely() throws IOException {
        Path path = Files.createTempFile("flashkv-wal-torn-batch", ".log");
        try {
            byte[] completeLog;
            try (WriteAheadLog wal = new WriteAheadLog(path)) {
                wal.appendBatch(List.of(
                        new Entry("first", new byte[]{2}),
                        new Entry("deleted", null),
                        new Entry("last", new byte[]{3})));
                completeLog = Files.readAllBytes(path);
            }

            assertEveryTruncatedBatchCut(path, completeLog, new byte[0], List.of());
        } finally {
            Files.deleteIfExists(path);
        }
    }

    private static void shouldPreserveRecordsBeforeTornBatch() throws IOException {
        Path path = Files.createTempFile("flashkv-wal-prefix-batch", ".log");
        try {
            byte[] validPrefix;
            byte[] completeLog;
            try (WriteAheadLog wal = new WriteAheadLog(path)) {
                wal.append("before", new byte[]{1});
                validPrefix = Files.readAllBytes(path);
                wal.appendBatch(List.of(
                        new Entry("first", new byte[]{2}),
                        new Entry("deleted", null),
                        new Entry("last", new byte[]{3})));
                completeLog = Files.readAllBytes(path);
            }

            assertEveryTruncatedBatchCut(path, completeLog, validPrefix, List.of("before"));
        } finally {
            Files.deleteIfExists(path);
        }
    }

    private static void assertEveryTruncatedBatchCut(
            Path path, byte[] completeLog, byte[] validPrefix, List<String> expectedReplay
    ) throws IOException {
        for (int cut = validPrefix.length; cut < completeLog.length; cut++) {
            Files.write(path, Arrays.copyOf(completeLog, cut));

            List<String> replayed = new ArrayList<>();
            Path backup = WriteAheadLog.recoverWithBackup(path, (key, value) -> replayed.add(key));

            assertEquals(expectedReplay, replayed, "replay at cut " + cut + " contains no operations from the batch");
            assertArrayEquals(validPrefix, Files.readAllBytes(path), "recovery at cut " + cut + " trims the entire batch record");
            if (backup != null) {
                Files.deleteIfExists(backup);
            }
        }
    }

    private static void shouldReplayLegacyWalRecords() throws IOException {
        Path path = Files.createTempFile("flashkv-wal-legacy", ".log");
        try {
            try (WriteAheadLog wal = new WriteAheadLog(path)) {
                wal.append("legacy-put", new byte[]{1});
                wal.append("legacy-delete", null);
            }

            List<String> operations = new ArrayList<>();
            int recordCount = WriteAheadLog.replay(path, (key, value) ->
                    operations.add(key + ":" + (value == null ? "delete" : value[0])));

            assertEquals(2, recordCount, "legacy single-operation records remain readable");
            assertEquals(List.of("legacy-put:1", "legacy-delete:delete"), operations,
                    "legacy put and tombstone replay correctly");
        } finally {
            Files.deleteIfExists(path);
        }
    }

    private static void shouldReplayNormalWriteAfterBatch() throws IOException {
        Path path = Files.createTempFile("flashkv-wal-batch-followed-by-write", ".log");
        try {
            try (WriteAheadLog wal = new WriteAheadLog(path)) {
                wal.appendBatch(List.of(
                        new Entry("batch-one", new byte[]{1}),
                        new Entry("batch-two", new byte[]{2})));
                wal.append("normal-after-batch", new byte[]{3});
            }

            List<String> operations = new ArrayList<>();
            int recordCount = WriteAheadLog.replay(path, (key, value) ->
                    operations.add(key + ":" + value[0]));

            assertEquals(2, recordCount, "one batch and one normal write are separate records");
            assertEquals(List.of("batch-one:1", "batch-two:2", "normal-after-batch:3"), operations,
                    "normal WAL append after a batch is replayed in order");
        } finally {
            Files.deleteIfExists(path);
        }
    }

    private static void appendAndReplay() throws IOException {
        Path path = Files.createTempFile("flashkv-wal", ".log");
        Files.delete(path);
        try (WriteAheadLog wal = new WriteAheadLog(path)) {
            for (int i = 0; i < 100; i++) {
                wal.append("key-" + i, ("value-" + i).getBytes(StandardCharsets.UTF_8));
            }
            wal.append("key-5", null); // tombstone
            assertEquals(Files.size(path), wal.sizeBytes(), "WAL counter matches file size");
        }

        Map<String, byte[]> replayed = new HashMap<>();
        List<String> order = new ArrayList<>();
        int count = WriteAheadLog.replay(path, (key, value) -> {
            replayed.put(key, value);
            order.add(key);
        });

        assertEquals(101, count, "replay count");
        assertEquals("key-0", order.get(0), "replay preserves append order");
        assertArrayEquals("value-7".getBytes(StandardCharsets.UTF_8), replayed.get("key-7"), "replayed value");
        assertTrue(replayed.containsKey("key-5") && replayed.get("key-5") == null,
                "tombstone replayed as null value");
        Files.delete(path);
    }

    private static void tornTailDoesNotAllocatePayload() throws IOException {
        Path path = Files.createTempFile("flashkv-wal", ".log");
        try {
            try (WriteAheadLog wal = new WriteAheadLog(path)) {
                wal.append("large", new byte[8 * 1024 * 1024]);
                wal.append("small", new byte[]{1});
            }
            try (var out = new java.io.DataOutputStream(new FileOutputStream(path.toFile(), true))) {
                out.writeInt(4 * 1024 * 1024);
                out.write(new byte[5]);
            }

            var bean = (com.sun.management.ThreadMXBean) java.lang.management.ManagementFactory.getThreadMXBean();
            long[] afterSmall = new long[1];
            List<String> keys = new ArrayList<>();
            WriteAheadLog.replay(path, (key, value) -> {
                keys.add(key);
                if (key.equals("small")) {
                    afterSmall[0] = bean.getCurrentThreadAllocatedBytes();
                }
            });
            long allocated = bean.getCurrentThreadAllocatedBytes() - afterSmall[0];

            assertEquals(List.of("large", "small"), keys, "both intact records replayed");
            assertTrue(allocated < 1024 * 1024, "torn tail allocated " + allocated + " bytes");
        } finally {
            Files.deleteIfExists(path);
        }
    }

    private static void payloadSizeLimit() throws IOException {
        Path path = Files.createTempFile("flashkv-wal", ".log");
        int limit = 64 * 1024 * 1024;
        // The keys take two and three UTF-8 bytes, respectively.
        byte[] value = new byte[limit - 2 * Integer.BYTES - 2];
        try {
            try (WriteAheadLog wal = new WriteAheadLog(path)) {
                wal.append("é", value);
                long before = Files.size(path);
                try {
                    wal.append("€", value);
                    throw new AssertionError("accepted a payload one byte over the limit");
                } catch (IllegalArgumentException e) {
                    assertTrue(e.getMessage().contains(String.valueOf(limit)), "error names the limit");
                }
                assertEquals(before, Files.size(path), "rejected append writes nothing");
                wal.append("later", new byte[]{1});
            }

            List<String> keys = new ArrayList<>();
            WriteAheadLog.replay(path, (key, bytes) -> keys.add(key));
            assertEquals(List.of("é", "later"), keys, "replay at the limit and after rejection");
        } finally {
            Files.deleteIfExists(path);
        }
    }

    private static void tornTailIsIgnored() throws IOException {
        Path path = Files.createTempFile("flashkv-wal", ".log");
        Files.delete(path);
        try (WriteAheadLog wal = new WriteAheadLog(path)) {
            for (int i = 0; i < 10; i++) {
                wal.append("key-" + i, ("value-" + i).getBytes(StandardCharsets.UTF_8));
            }
        }

        // Simulate a crash mid-append: a length header promising 50 bytes
        // followed by only a few garbage bytes.
        try (FileOutputStream out = new FileOutputStream(path.toFile(), true)) {
            out.write(new byte[]{0, 0, 0, 50, 1, 2, 3, 4, 5});
        }

        byte[] before = Files.readAllBytes(path);
        int count = WriteAheadLog.replay(path, (key, value) -> {
        });
        assertArrayEquals(before, Files.readAllBytes(path), "plain replay leaves the torn tail alone");
        assertEquals(10, count, "torn tail record must be skipped, intact records kept");
        Files.delete(path);
    }

    private static void damagedMiddleRecordStopsReplay() throws IOException {
        Path path = Files.createTempFile("flashkv-wal", ".log");
        byte[] firstValue = "one".getBytes(StandardCharsets.UTF_8);
        byte[] middleValue = "two".getBytes(StandardCharsets.UTF_8);
        byte[] lastValue = "three".getBytes(StandardCharsets.UTF_8);
        Entry first = new Entry("first", firstValue);
        Entry middle = new Entry("middle", middleValue);
        Entry last = new Entry("last", lastValue);

        try {
            long middleStart;
            long middleEnd;
            try (WriteAheadLog wal = new WriteAheadLog(path)) {
                wal.append(first.key(), firstValue);
                middleStart = wal.sizeBytes();
                wal.append(middle.key(), middleValue);
                middleEnd = wal.sizeBytes();
                wal.append(last.key(), lastValue);
            }

            byte[] intact = Files.readAllBytes(path);
            List<Entry> baseline = new ArrayList<>();
            int baselineCount = WriteAheadLog.replay(path, (key, value) -> baseline.add(new Entry(key, value)));
            assertEquals(3, baselineCount, "undamaged log replays all three records");
            assertEquals(List.of(first, middle, last), baseline, "undamaged log preserves order and values");

            for (int i = (int) middleStart; i < (int) middleEnd; i++) {
                byte[] damaged = intact.clone();
                damaged[i] ^= 1;
                Files.write(path, damaged);

                List<Entry> replayed = new ArrayList<>();
                int count = WriteAheadLog.replay(path, (key, value) -> replayed.add(new Entry(key, value)));
                assertEquals(1, count, "replay must stop before damaged middle record at byte " + i);
                assertEquals(List.of(first), replayed,
                        "replay must return only records before damaged middle record at byte " + i);
            }
        } finally {
            Files.deleteIfExists(path);
        }
    }

    private static void failedRecoveryLeavesLogAlone() throws IOException {
        Path path = Files.createTempFile("flashkv-wal", ".log");
        try {
            try (WriteAheadLog wal = new WriteAheadLog(path)) {
                wal.append("first", new byte[]{1});
                wal.append("second", new byte[]{2});
            }
            byte[] before = Files.readAllBytes(path);
            IllegalStateException failure = new IllegalStateException("consumer failed");
            try {
                WriteAheadLog.recover(path, (key, value) -> {
                    if (key.equals("second")) {
                        throw failure;
                    }
                });
                throw new AssertionError("recovery swallowed the failure");
            } catch (IllegalStateException e) {
                assertTrue(e == failure, "propagate the original failure");
            }
            assertArrayEquals(before, Files.readAllBytes(path), "failed recovery preserves the log");
        } finally {
            Files.deleteIfExists(path);
        }
    }

    private static void rotateStartsFresh() throws IOException {
        Path path = Files.createTempFile("flashkv-wal", ".log");
        Files.delete(path);
        try (WriteAheadLog wal = new WriteAheadLog(path)) {
            wal.append("old", "x".getBytes(StandardCharsets.UTF_8));
            wal.rotate();
            assertEquals(0L, wal.sizeBytes(), "rotation resets WAL size");
            wal.append("new", "y".getBytes(StandardCharsets.UTF_8));
            assertEquals(Files.size(path), wal.sizeBytes(), "WAL counter matches file size");
        }
        List<String> keys = new ArrayList<>();
        WriteAheadLog.replay(path, (key, value) -> keys.add(key));
        assertEquals(List.of("new"), keys, "rotate discards old records");
        Files.delete(path);
    }

    private static void sizeIncludesExistingLog() throws IOException {
        Path path = Files.createTempFile("flashkv-wal", ".log");

        try {
            try (WriteAheadLog wal = new WriteAheadLog(path)) {
                assertEquals(0L, wal.sizeBytes(), "new WAL is empty");
                wal.append("old", "x".getBytes(StandardCharsets.UTF_8));
            }

            long existingSize = Files.size(path);

            try (WriteAheadLog wal = new WriteAheadLog(path)) {
                assertEquals(existingSize, wal.sizeBytes(), "reopened WAL includes existing records");
                wal.append("new", "y".getBytes(StandardCharsets.UTF_8));
                assertEquals(Files.size(path), wal.sizeBytes(), "WAL counter matches file size after reopening and appending");
            }

        } finally {
            Files.deleteIfExists(path);
        }
    }

    private static void failedWriteBlocksFurtherAppends() throws IOException {
        // Linux's full device rejects every write with ENOSPC.
        Path full = Path.of("/dev/full");
        if (!System.getProperty("os.name").equals("Linux") || !Files.isWritable(full)) {
            return;
        }
        WriteAheadLog wal = new WriteAheadLog(full);
        try {
            try {
                wal.append("first", new byte[]{1});
                throw new AssertionError("write to full device succeeded");
            } catch (IOException expected) {
                // A failed append may have left an incomplete record.
            }
            try {
                wal.append("later", new byte[]{2});
                throw new AssertionError("accepted another write after failure");
            } catch (IOException e) {
                assertTrue(e.getMessage().contains("WAL unavailable"), "blocked before another write");
            }
        } finally {
            try {
                wal.close();
            } catch (IOException expected) {
                // Closing the buffered stream retries the failed flush.
            }
        }
    }

    private static void failedBatchWriteBlocksFurtherAppends() throws IOException {
        Path full = Path.of("/dev/full");
        if (!System.getProperty("os.name").equals("Linux") || !Files.isWritable(full)) {
            return;
        }

        WriteAheadLog wal = new WriteAheadLog(full);
        try {
            try {
                wal.appendBatch(List.of(new Entry("first", new byte[]{1})));
                throw new AssertionError("batch write to full device succeeded");
            } catch (IOException expected) {
                // A failed batch append may have left an incomplete WAL record.
            }

            try {
                wal.appendBatch(List.of(new Entry("later-batch", new byte[]{2})));
                throw new AssertionError("accepted another batch after failure");
            } catch (IOException e) {
                assertTrue(e.getMessage().contains("WAL unavailable"),
                        "another batch is blocked after failed batch append");
            }

            try {
                wal.append("later-write", new byte[]{3});
                throw new AssertionError("accepted a normal write after failed batch append");
            } catch (IOException e) {
                assertTrue(e.getMessage().contains("WAL unavailable"),
                        "normal write is blocked after failed batch append");
            }
        } finally {
            try {
                wal.close();
            } catch (IOException expected) {
                // Closing the buffered stream retries the failed flush.
            }
        }
    }

    private static void syncOnWriteForcesAppends() throws IOException {
        // The null device accepts writes but cannot be synced, so a failed append proves
        // that sync was requested. Never rotate this WAL: that would try to delete the device.
        String os = System.getProperty("os.name", "");
        Path nullDevice;
        if (os.equals("Linux")) {
            nullDevice = Path.of("/dev/null");
        } else if (os.startsWith("Windows")) {
            nullDevice = Path.of("NUL");
        } else {
            return;
        }

        try (WriteAheadLog wal = new WriteAheadLog(nullDevice, false)) {
            wal.append("unsynced", new byte[]{1});
        }

        try (WriteAheadLog wal = new WriteAheadLog(nullDevice, true)) {
            boolean syncFailed = false;
            try {
                wal.append("synced", new byte[]{1});
            } catch (SyncFailedException expected) {
                syncFailed = true;
            }
            assertTrue(syncFailed, "append with syncOnWrite syncs the log file");
            try {
                wal.append("later", new byte[]{2});
                throw new AssertionError("accepted another write after a failed sync");
            } catch (IOException e) {
                assertTrue(e.getMessage().contains("WAL unavailable"), "blocked after a failed sync");
            }
        }
    }

    private WALTest() {
    }
}
