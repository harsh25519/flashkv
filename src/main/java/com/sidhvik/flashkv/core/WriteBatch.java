package com.sidhvik.flashkv.core;

import java.util.ArrayList;
import java.util.List;

/**
 * An ordered collection of puts and deletes.
 *
 * <p>Repeated operations on the same key are retained in insertion order.
 * The batch is not thread-safe.
 */
public final class WriteBatch {

    private final List<Entry> operations = new ArrayList<>();

    /**
     * Adds a put operation.
     *
     * @throws IllegalArgumentException if the key or value is null
     */
    public WriteBatch put(String key, byte[] value) {
        if (key == null) {
            throw new IllegalArgumentException("key must be non-null");
        }
        if (value == null) {
            throw new IllegalArgumentException("value must be non-null");
        }
        operations.add(new Entry(key, value.clone()));
        return this;
    }

    /**
     * Adds a delete operation.
     *
     * @throws IllegalArgumentException if the key is null
     */
    public WriteBatch delete(String key) {
        if (key == null) {
            throw new IllegalArgumentException("key must be non-null");
        }
        operations.add(new Entry(key, null));
        return this;
    }

    public int size() {
        return operations.size();
    }

    public boolean isEmpty() {
        return operations.isEmpty();
    }

    /**
     * Returns an immutable snapshot in insertion order.
     * Value arrays in the snapshot do not alias this batch.
     */
    public List<Entry> operations() {
        List<Entry> snapshot = new ArrayList<>(operations.size());
        for (Entry operation : operations) {
            byte[] value = operation.value();
            snapshot.add(new Entry(operation.key(), value == null ? null : value.clone()));
        }
        return List.copyOf(snapshot);
    }
}
