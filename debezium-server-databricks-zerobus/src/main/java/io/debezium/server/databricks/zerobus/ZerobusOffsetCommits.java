/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.server.databricks.zerobus;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Consumer;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.event.Observes;

import io.debezium.engine.DebeziumEngine.CommittedOffsets;
import io.debezium.runtime.events.OffsetsCommittedEvent;

/**
 * Tells the Zerobus consumers which source offsets the engine committed.
 * <p>
 * The consumer is a dependent bean, and an observer method of a dependent bean is called on a new instance, not on the
 * one Debezium Server uses. So the consumer registers here, and this bean observes the event.
 */
@ApplicationScoped
public class ZerobusOffsetCommits {

    private final List<Consumer<CommittedOffsets>> listeners = new CopyOnWriteArrayList<>();

    void register(Consumer<CommittedOffsets> listener) {
        listeners.add(listener);
    }

    void unregister(Consumer<CommittedOffsets> listener) {
        listeners.remove(listener);
    }

    void offsetsCommitted(@Observes OffsetsCommittedEvent event) {
        listeners.forEach(listener -> listener.accept(event.getCommittedOffsets()));
    }
}
