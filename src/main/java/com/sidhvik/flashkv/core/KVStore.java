package com.sidhvik.flashkv.core;

import java.io.Closeable;
import java.io.IOException;
import java.util.List;
import java.util.function.UnaryOperator;

/**
 * Public API of the storage engine.
 *
 * <p>Keys, values, and scan bounds must be non-null, and keys and scan bounds
 * must be valid Unicode (no unpaired UTF-16 surrogates); implementations reject
 * invalid arguments with {@link IllegalArgumentException}, even on an empty store.
 */
public interface KVStore extends Closeable {

    /**
     * Insert or overwrite a key.
     *
     * @throws IllegalArgumentException if {@code key} or {@code value} is null,
     *                                  or if {@code key} contains an unpaired surrogate
     */
    void put(String key, byte[] value) throws IOException;

    /**
     * Point lookup. Returns null if the key is absent or deleted.
     *
     * @throws IllegalArgumentException if {@code key} is null
     *                                  or contains an unpaired surrogate
     */
    byte[] get(String key) throws IOException;

    /**
     * Change a key in one step: read its value, pass it to {@code change},
     * store what comes back and return it, with no other write to the store
     * in between.
     *
     * <p>{@code change} gets null when the key is absent, and the key is
     * deleted when {@code change} returns null. When {@code change} throws,
     * the stored value stays as it was, even if the array it was given had
     * been changed by then.
     *
     * <p>The store is locked while {@code change} runs, so every call from another
     * thread waits. Keep it short, never wait in it for a thread that uses the
     * store, and do not write to the store from inside it.
     *
     * @return the value that is now stored, or null when the key was deleted
     * @throws IllegalArgumentException if {@code key} or {@code change} is null,
     *                                  or if {@code key} contains an unpaired surrogate
     */
    byte[] update(String key, UnaryOperator<byte[]> change) throws IOException;

    /**
     * Delete a key (writes a tombstone).
     *
     * @throws IllegalArgumentException if {@code key} is null
     *                                  or contains an unpaired surrogate
     */
    void delete(String key) throws IOException;

    /**
     * Ordered range scan over [from, to], both bounds inclusive.
     * Keys follow {@link String#compareTo(String)} order, so {@code user:10}
     * precedes {@code user:9}. Returns an empty list if {@code from} follows {@code to}.
     *
     * @throws IllegalArgumentException if {@code from} or {@code to} is null
     *                                  or contains an unpaired surrogate
     */
    List<Entry> scan(String from, String to) throws IOException;

    /**
     * Applies the puts and deletes in {@code batch} as one atomic operation.
     * Operations run in insertion order, so later operations on the same key
     * take precedence. An empty batch has no effect.
     *
     * @param batch the ordered operations to apply
     * @throws IllegalArgumentException if {@code batch} is null, contains an
     *                                  invalid-Unicode key, or exceeds the WAL
     *                                  payload size limit
     * @throws IOException if the batch cannot be written to the WAL or applied
     */
    void write(WriteBatch batch) throws IOException;
}
