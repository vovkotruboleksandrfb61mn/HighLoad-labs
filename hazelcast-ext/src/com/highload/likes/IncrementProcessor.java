package com.highload.likes;

import com.hazelcast.map.EntryProcessor;
import com.hazelcast.nio.ObjectDataInput;
import com.hazelcast.nio.ObjectDataOutput;
import com.hazelcast.nio.serialization.IdentifiedDataSerializable;

import java.util.Map;

/**
 * Adds one to a counter on the member that owns the key (Task Adv 1 extras).
 *
 * <p>The member runs an entry processor on the partition thread of the key,
 * so no other operation on that key interleaves: the increment is atomic
 * without a lock or a retry on the client. A missing entry is loaded through
 * the map's MapLoader first and counts as 0 if the table has no row either.
 * The new value goes to the MapStore like any other change (at once with
 * write-through, later with write-behind), and to the backup replica, which
 * runs the same processor.
 *
 * <p>The client sends it as an IdentifiedDataSerializable without fields
 * (factory {@link LikesSerializableFactory#FACTORY_ID}, class {@link #CLASS_ID}).
 */
public class IncrementProcessor implements EntryProcessor<Long, Long, Long>, IdentifiedDataSerializable {
    public static final int CLASS_ID = 1;

    @Override
    public Long process(Map.Entry<Long, Long> entry) {
        Long current = entry.getValue();
        long next = (current == null ? 0L : current) + 1L;
        entry.setValue(next);
        return next;
    }

    @Override
    public int getFactoryId() {
        return LikesSerializableFactory.FACTORY_ID;
    }

    @Override
    public int getClassId() {
        return CLASS_ID;
    }

    @Override
    public void writeData(ObjectDataOutput out) {
    }

    @Override
    public void readData(ObjectDataInput in) {
    }
}
