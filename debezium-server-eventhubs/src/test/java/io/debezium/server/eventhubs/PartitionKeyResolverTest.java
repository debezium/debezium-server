/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.server.eventhubs;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * Verifies that {@link PartitionKeyResolver} returns the same results as the Azure SDK.
 */
public class PartitionKeyResolverTest {

    /**
     * Values from {@code PartitionResolverTests} in the Azure SDK.
     */
    static Stream<Arguments> sdkTestHashes() {
        return Stream.of(
                Arguments.of("7", -15263),
                Arguments.of("131", 30562),
                Arguments.of("7149583486996073602", 12977),
                Arguments.of("FWfAT", -22341),
                Arguments.of("sOdeEAsyQoEuEFPGerWO", -6503),
                Arguments.of("FAyAIctPeCgmiwLKbJcyswoHglHVjQdvtBowLACDNORsYvOcLddNJYDmhAVkbyLOrHTKLneMNcbgWVlasVywOByANjs", 5226),
                Arguments.of("1XYM6!(7(lF5wq4k4m*e$Nc!1ezLJv*1YK1Y-C^*&B$O)lq^iUkG(TNzXG;Zi#z2Og*Qq0#^*k):vXh$3,C7We7%W0meJ;b3,rQCg^J;^twXgs5E$$hWKxqp",
                        23950),
                Arguments.of("E(x;RRIaQcJs*P;D&jTPau-4K04oqr:lF6Z):ERpo&;9040qyV@G1_c9mgOs-8_8/10Fwa-7b7-yP!T-!IH&968)FWuI;(^g$2fN;)HJ^^yTn:",
                        -29304),
                Arguments.of("!c*_!I@1^c", 15372),
                Arguments.of("p4*!jioeO/z-!-;w:dh", -3104),
                Arguments.of("$0cb", 26269),
                Arguments.of("-4189260826195535198", 453));
    }

    /**
     * Values returned by version 5.22.1 of the Azure SDK for keys that its own tests don't cover.
     */
    static Stream<Arguments> sdkComputedHashes() {
        return Stream.of(
                // Empty
                Arguments.of("", 0),
                // Around the 12-byte block boundary
                Arguments.of("abcdefghijk", -2676),
                Arguments.of("abcdefghijkl", -2373),
                Arguments.of("abcdefghijklm", -31855),
                Arguments.of("abcdefghijklmnopqrstuvwx", 26788),
                Arguments.of("abcdefghijklmnopqrstuvwxy", -2321),
                // Non-ASCII, where the UTF-8 bytes are negative
                Arguments.of("é", 29276),
                Arguments.of("aé", 11802),
                Arguments.of("日本", -8762),
                Arguments.of("🙂key", 11961),
                Arguments.of("ключ", -32174),
                Arguments.of("ключ-123", -4966),
                Arguments.of("naïve-café", 32400),
                Arguments.of("ééééééé", -7307),
                Arguments.of("日本語キー", -23104));
    }

    @ParameterizedTest
    @MethodSource({ "sdkTestHashes", "sdkComputedHashes" })
    public void shouldComputeSameHashAsSdk(String partitionKey, int expectedHash) {
        assertThat(PartitionKeyResolver.hash(partitionKey)).isEqualTo((short) expectedHash);
    }

    /**
     * Partitions returned by version 5.22.1 of the Azure SDK for 1, 4, 7 and 32 partitions, and for the
     * partition IDs 3, 0, 7 and 5.
     */
    static Stream<Arguments> sdkPartitions() {
        return Stream.of(
                Arguments.of("key-1", List.of("0", "2", "3", "6", "7")),
                Arguments.of("key-2", List.of("0", "1", "6", "9", "0")),
                Arguments.of("abcdefghijklm", List.of("0", "3", "5", "15", "5")),
                Arguments.of("🙂key", List.of("0", "1", "5", "25", "0")),
                Arguments.of("ключ", List.of("0", "2", "2", "14", "7")),
                Arguments.of("ééééééé", List.of("0", "3", "6", "11", "5")));
    }

    @ParameterizedTest
    @MethodSource("sdkPartitions")
    public void shouldChooseSamePartitionAsSdk(String partitionKey, List<String> expectedPartitions) {
        final List<String> partitions = Stream.of(partitionIds(1), partitionIds(4), partitionIds(7), partitionIds(32), List.of("3", "0", "7", "5"))
                .map(partitionIds -> PartitionKeyResolver.resolve(partitionKey, partitionIds))
                .toList();

        assertThat(partitions).isEqualTo(expectedPartitions);
    }

    @Test
    public void shouldUseOrderOfPartitionIds() {
        assertThat(PartitionKeyResolver.resolve("key-1", List.of("0", "1", "2", "3"))).isEqualTo("2");
        assertThat(PartitionKeyResolver.resolve("key-1", List.of("3", "2", "1", "0"))).isEqualTo("1");
    }

    private static List<String> partitionIds(int count) {
        return IntStream.range(0, count).mapToObj(String::valueOf).toList();
    }
}
