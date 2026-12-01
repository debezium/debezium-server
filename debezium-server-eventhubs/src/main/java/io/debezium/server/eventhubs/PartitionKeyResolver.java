/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.server.eventhubs;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.List;

/*
 * The hash in this class is ported from com.azure.messaging.eventhubs.PartitionResolver in the Azure SDK for Java,
 * https://github.com/Azure/azure-sdk-for-java, which is distributed under the following license:
 *
 * The MIT License (MIT)
 *
 * Copyright (c) 2015 Microsoft
 *
 * Permission is hereby granted, free of charge, to any person obtaining a copy
 * of this software and associated documentation files (the "Software"), to deal
 * in the Software without restriction, including without limitation the rights
 * to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
 * copies of the Software, and to permit persons to whom the Software is
 * furnished to do so, subject to the following conditions:
 *
 * The above copyright notice and this permission notice shall be included in all
 * copies or substantial portions of the Software.
 *
 * THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
 * IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
 * FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
 * AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
 * LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
 * OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
 * SOFTWARE.
 */
/**
 * Chooses the partition for a partition key in the same way as the Azure SDK, whose own implementation isn't public.
 * <p>
 * This matches the SDK, but the Event Hubs service may still place the same key on a different partition. Any change
 * to the hash, including to how it treats negative bytes, moves existing keys to other partitions.
 */
final class PartitionKeyResolver {

    private PartitionKeyResolver() {
    }

    /**
     * Returns the ID of the partition for the given key.
     *
     * @param partitionKey the partition key
     * @param partitionIds the available partition IDs, in the order returned by Event Hubs; may not be empty
     * @return the partition ID
     */
    static String resolve(String partitionKey, List<String> partitionIds) {
        return partitionIds.get(Math.abs(hash(partitionKey) % partitionIds.size()));
    }

    /**
     * Computes Jenkins' lookup3 hash of the UTF-8 encoded key, with both seeds set to zero.
     */
    static short hash(String partitionKey) {
        final byte[] data = partitionKey.getBytes(StandardCharsets.UTF_8);
        final ByteBuffer buffer = ByteBuffer.wrap(data).order(ByteOrder.LITTLE_ENDIAN);

        int a = 0xdeadbeef + data.length;
        int b = a;
        int c = a;

        int index = 0;
        int size = data.length;

        while (size > 12) {
            a += buffer.getInt(index);
            b += buffer.getInt(index + 4);
            c += buffer.getInt(index + 8);

            a -= c;
            a ^= Integer.rotateLeft(c, 4);
            c += b;

            b -= a;
            b ^= Integer.rotateLeft(a, 6);
            a += c;

            c -= b;
            c ^= Integer.rotateLeft(b, 8);
            b += a;

            a -= c;
            a ^= Integer.rotateLeft(c, 16);
            c += b;

            b -= a;
            b ^= Integer.rotateLeft(a, 19);
            a += c;

            c -= b;
            c ^= Integer.rotateLeft(b, 4);
            b += a;

            index += 12;
            size -= 12;
        }

        if (size == 0) {
            return (short) (c ^ b);
        }

        // Add the last 1 to 12 bytes: whole words first, then any remaining bytes, which are signed.
        if (size >= 4) {
            a += buffer.getInt(index);
        }
        else {
            a += remainingBytes(data, index, size);
        }
        if (size >= 8) {
            b += buffer.getInt(index + 4);
        }
        else if (size > 4) {
            b += remainingBytes(data, index + 4, size - 4);
        }
        if (size == 12) {
            c += buffer.getInt(index + 8);
        }
        else if (size > 8) {
            c += remainingBytes(data, index + 8, size - 8);
        }

        c ^= b;
        c -= Integer.rotateLeft(b, 14);

        a ^= c;
        a -= Integer.rotateLeft(c, 11);

        b ^= a;
        b -= Integer.rotateLeft(a, 25);

        c ^= b;
        c -= Integer.rotateLeft(b, 16);

        a ^= c;
        a -= Integer.rotateLeft(c, 4);

        b ^= a;
        b -= Integer.rotateLeft(a, 14);

        c ^= b;
        c -= Integer.rotateLeft(b, 24);

        return (short) (c ^ b);
    }

    private static int remainingBytes(byte[] data, int index, int count) {
        int sum = 0;
        for (int i = 0; i < count; i++) {
            sum += data[index + i] << (8 * i);
        }
        return sum;
    }
}
