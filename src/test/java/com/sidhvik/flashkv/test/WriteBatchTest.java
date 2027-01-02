package com.sidhvik.flashkv.test;

import com.sidhvik.flashkv.core.Entry;
import com.sidhvik.flashkv.core.WriteBatch;

import java.util.List;

import static com.sidhvik.flashkv.test.Asserts.assertArrayEquals;
import static com.sidhvik.flashkv.test.Asserts.assertEquals;
import static com.sidhvik.flashkv.test.Asserts.assertTrue;

public final class WriteBatchTest {

    public static void run(){
        putOperationsArePreserved();
        deleteOperationIsStoredAsTombstone();
        operationsPreserveInsertionOrder();
        valuesAreDefensivelyCopied();
        nullArgumentsAreRejected();
        returnedSnapshotIsImmutable();
        emptyBatchHasNoOperations();
    }

    private static void putOperationsArePreserved() {
        WriteBatch batch = new WriteBatch()
                .put("k", new byte[]{1, 2})
                .put("l", new byte[]{3});

        assertEquals(2, batch.size(), "size after puts");
        List<Entry> operations = batch.operations();
        assertEquals("k", operations.get(0).key(), "first put key");
        assertArrayEquals(new byte[]{1, 2}, operations.get(0).value(), "first put value");
        assertEquals("l", operations.get(1).key(), "second put key");
        assertArrayEquals(new byte[]{3}, operations.get(1).value(), "second put value");
    }

    private static void deleteOperationIsStoredAsTombstone() {
        WriteBatch batch = new WriteBatch().delete("removed");
        Entry operation = batch.operations().getFirst();

        assertEquals("removed", operation.key(), "delete key is preserved");
        assertTrue(operation.isTombstone(), "delete operation is represented as tombstone");
    }

    private static void operationsPreserveInsertionOrder() {
        WriteBatch batch = new WriteBatch()
                .put("same", new byte[]{1})
                .delete("other")
                .put("same", new byte[]{2})
                .delete("same");

        List<Entry> operations = batch.operations();
        assertEquals(4, operations.size(), "all operations are retained");
        assertEquals("same", operations.get(0).key(), "first operation key");
        assertArrayEquals(new byte[]{1}, operations.get(0).value(), "first operation value");
        assertEquals("other", operations.get(1).key(), "second operation key");
        assertTrue(operations.get(1).isTombstone(), "second operation is delete");
        assertEquals("same", operations.get(2).key(), "third operation key");
        assertArrayEquals(new byte[]{2}, operations.get(2).value(), "third operation value");
        assertEquals("same", operations.get(3).key(), "fourth operation key");
        assertTrue(operations.get(3).isTombstone(), "fourth operation is delete");
    }

    private static void valuesAreDefensivelyCopied() {
        byte[] input = {1, 2, 3};
        WriteBatch batch = new WriteBatch().put("k", input);
        input[0] = 9;

        List<Entry> snapshot = batch.operations();
        snapshot.getFirst().value()[1] = 9;

        assertArrayEquals(new byte[]{1, 2, 3}, batch.operations().getFirst().value(),
                "changes to input and returned value arrays do not alter the batch");
    }

    private static void nullArgumentsAreRejected() {
        WriteBatch batch = new WriteBatch();

        assertPutRejectsNullKey(batch);
        assertPutRejectsNullValue(batch);
        assertDeleteRejectsNullKey(batch);
        assertEquals(0, batch.size(), "null arguments add no operations");
    }

    private static void assertPutRejectsNullKey(WriteBatch batch) {
        try {
            batch.put(null, new byte[]{1});
            throw new AssertionError("put accepted a null key");
        } catch (IllegalArgumentException expected) {
            assertEquals("key must be non-null", expected.getMessage(), "null put key message");
        }
    }

    private static void assertPutRejectsNullValue(WriteBatch batch) {
        try {
            batch.put("k", null);
            throw new AssertionError("put accepted a null value");
        } catch (IllegalArgumentException expected) {
            assertEquals("value must be non-null", expected.getMessage(), "null put value message");
        }
    }

    private static void assertDeleteRejectsNullKey(WriteBatch batch) {
        try {
            batch.delete(null);
            throw new AssertionError("delete accepted a null key");
        } catch (IllegalArgumentException expected) {
            assertEquals("key must be non-null", expected.getMessage(), "null delete key message");
        }
    }

    private static void returnedSnapshotIsImmutable() {
        WriteBatch batch = new WriteBatch().put("k", new byte[]{1});
        List<Entry> snapshot = batch.operations();

        try {
            snapshot.clear();
            throw new AssertionError("batch operations snapshot is mutable");
        } catch (UnsupportedOperationException expected) {
            assertEquals(1, batch.size(), "snapshot mutation does not alter batch size");
            assertArrayEquals(new byte[]{1}, batch.operations().get(0).value(),
                    "snapshot mutation does not alter batch value");
        }
    }

    private static void emptyBatchHasNoOperations() {
        WriteBatch batch = new WriteBatch();
        assertEquals(0, batch.size(), "size of empty batch");
        assertTrue(batch.isEmpty(), "empty batch is empty");
        assertTrue(batch.operations().isEmpty(), "empty batch returns no operations");
    }

}
