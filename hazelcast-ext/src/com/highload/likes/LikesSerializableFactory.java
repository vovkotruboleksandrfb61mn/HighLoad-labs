package com.highload.likes;

import com.hazelcast.nio.serialization.DataSerializableFactory;
import com.hazelcast.nio.serialization.IdentifiedDataSerializable;

/** Creates the classes of this package by class id; registered in the member config. */
public class LikesSerializableFactory implements DataSerializableFactory {
    public static final int FACTORY_ID = 1001;

    @Override
    public IdentifiedDataSerializable create(int classId) {
        return classId == IncrementProcessor.CLASS_ID ? new IncrementProcessor() : null;
    }
}
