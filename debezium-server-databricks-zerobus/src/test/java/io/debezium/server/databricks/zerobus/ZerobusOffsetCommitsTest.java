/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.server.databricks.zerobus;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;

import org.junit.jupiter.api.Test;

import io.debezium.doc.FixFor;
import io.debezium.engine.DebeziumEngine.CommittedOffsets;
import io.debezium.runtime.events.OffsetsCommittedEvent;

class ZerobusOffsetCommitsTest {

    @Test
    @FixFor("debezium/dbz#3266")
    void passesTheCommittedOffsetsToTheRegisteredConsumers() {
        final ZerobusOffsetCommits commits = new ZerobusOffsetCommits();
        final List<CommittedOffsets> received = new ArrayList<>();
        final Consumer<CommittedOffsets> listener = received::add;
        final CommittedOffsets first = committed(1);

        commits.register(listener);
        commits.offsetsCommitted(new OffsetsCommittedEvent(null, first));
        commits.unregister(listener);
        commits.offsetsCommitted(new OffsetsCommittedEvent(null, committed(2)));

        assertThat(received).containsExactly(first);
    }

    private static CommittedOffsets committed(long id) {
        return new CommittedOffsets() {
            @Override
            public long id() {
                return id;
            }

            @Override
            public Map<Map<String, ?>, Map<String, ?>> offsets() {
                return Map.of(Map.of("server", "a"), Map.of("lsn", id));
            }
        };
    }
}
