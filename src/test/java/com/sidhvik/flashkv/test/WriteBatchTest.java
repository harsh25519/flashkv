package com.sidhvik.flashkv.test;

import com.sidhvik.flashkv.core.WriteBatch;

import static com.sidhvik.flashkv.test.Asserts.assertEquals;
import static com.sidhvik.flashkv.test.Asserts.assertTrue;

public final class WriteBatchTest {

    public static void run(){
        putInsertionOrder();
        deleteAsTombstone();
        repeatedOperationsRetainInsertionOrder();
        modifyOriginalByteArrayDoesNotAffectBatch();
        modifyReturnedOperationsDoesNotAffectBatch();
        emptyBatchTest();
    }

    private static void putInsertionOrder(){
        WriteBatch batch = new WriteBatch();
        batch.put("k", new byte[]{1});
        batch.put("l", new byte[]{2});
        assertEquals(2, batch.size(), "size after puts");
        assertEquals("k", batch.operations().get(0).key(), "first put key");
        assertEquals("l", batch.operations().get(1).key(), "second put key");
    }

    private static void deleteAsTombstone(){
        WriteBatch batch = new WriteBatch();
        batch.put("i", new byte[]{3});
        batch.delete("k");
        assertEquals(2, batch.size(), "size after put and delete operation");
        assertTrue(batch.operations().get(1).isTombstone(), "delete operation is a tombstone");
    }

    private static void repeatedOperationsRetainInsertionOrder(){
        WriteBatch batch = new WriteBatch();
        batch.put("k", new byte[]{1});
        batch.put("k", new byte[]{2});
        batch.delete("k");
        assertEquals(3, batch.size(), "size after repeated operations");
        assertEquals("k", batch.operations().get(0).key(), "first operation key");
        assertEquals("k", batch.operations().get(1).key(), "second operation key");
        assertEquals("k", batch.operations().get(2).key(), "third operation key");
    }

    private static void modifyOriginalByteArrayDoesNotAffectBatch(){
        WriteBatch batch = new WriteBatch();
        byte[] value = new byte[]{1, 2, 3};
        batch.put("k", value);
        value[0] = 9;
        assertEquals(1, batch.size(), "size after put");
        assertEquals((byte)1, batch.operations().get(0).value()[0], "batch value is unaffected by original array modification");
    }

    private static void modifyReturnedOperationsDoesNotAffectBatch(){
        WriteBatch batch = new WriteBatch();
        batch.put("k", new byte[]{1, 2, 3});
        batch.delete("l");
        batch.operations().get(0).value()[0] = 9;
        assertEquals(2, batch.size(), "size after put");
        assertEquals((byte)1, batch.operations().get(0).value()[0], "batch value is unaffected by modification of returned operations");
    }

    private static void emptyBatchTest(){
        WriteBatch batch = new WriteBatch();
        assertEquals(0, batch.size(), "size of empty batch");
        assertTrue(batch.isEmpty(), "empty batch is empty");
    }

}
