/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.activemq.util;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

import java.io.ByteArrayInputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.apache.activemq.command.ActiveMQMapMessage;
import org.apache.activemq.command.ActiveMQMessage;
import org.apache.activemq.command.ActiveMQStreamMessage;
import org.apache.activemq.command.ActiveMQTextMessage;
import org.apache.activemq.util.MarshallingValidationSupport.ActiveMQUnmarshalEOFException;
import org.fusesource.hawtbuf.UTF8Buffer;
import org.junit.Test;

public class MarshallingValidationSupportTest {

    private static final String REMAINING_ERROR = "Read is greater than remaining available data in the stream";

    @Test
    public void testUnmarshalPrimitiveMap() throws Exception {
        Map<String, Object> testMap = new HashMap<>();
        testMap.put("key1", "value1");
        // nested map with nested collection, should require depth of 2 being allowed
        Map<String, Object> nested = new HashMap<>();
        nested.put("string", "string");
        nested.put("nested", Arrays.<Object>asList("one"));
        testMap.put("key2", nested);

        ByteArrayOutputStream bytesOut = new ByteArrayOutputStream();
        MarshallingSupport.marshalPrimitiveMap(testMap, new DataOutputStream(bytesOut));
        DataInputStream dataIn = input(bytesOut.toByteArray());

        // allowed
        MarshallingValidationSupport.validatePrimitiveMap(dataIn, 10);
        assertEquals(0, dataIn.available());
        dataIn.reset();
        assertEquals(2, MarshallingSupport.unmarshalPrimitiveMap(dataIn).size());

        // max depth violated
        dataIn.reset();
        assertException(() -> MarshallingValidationSupport.validatePrimitiveMap(dataIn, 1),
                ActiveMQUnmarshalEOFException.class, "Max unmarshaling depth: 1 exceeded, depth: 2");
    }

    @Test
    public void testUnmarshalPrimitiveList() throws Exception {
        List<Object> testList = new ArrayList<>();
        testList.add("value");
        // nested list with nested collection, should require depth of 2 being allowed
        testList.add(Arrays.<Object>asList(Arrays.<Object>asList("one")));
        Map<String, Object> nested = new HashMap<>();
        nested.put("one", "two");
        nested.put("three", "four");
        testList.add(nested);

        ByteArrayOutputStream bytesOut = new ByteArrayOutputStream();
        MarshallingSupport.marshalPrimitiveList(testList, new DataOutputStream(bytesOut));
        DataInputStream dataIn = input(bytesOut.toByteArray());

        // allowed
        MarshallingValidationSupport.validatePrimitiveList(dataIn, 2);
        assertEquals(0, dataIn.available());

        // max depth violated
        dataIn.reset();
        assertException(() -> MarshallingValidationSupport.validatePrimitiveList(dataIn, 1),
                ActiveMQUnmarshalEOFException.class, "Max unmarshaling depth: 1 exceeded, depth: 2");
    }

    @Test
    public void testUnknownPrimitiveAndRemainingBufferLimit() throws Exception {
        DataInputStream unknownType = input(new byte[] {99});
        assertException(() -> MarshallingValidationSupport.validatePrimitive(unknownType),
                IOException.class, "Unknown primitive type: 99");

        DataInputStream withinRemaining = input(new byte[] {1, 2});
        assertEquals(2, MarshallingValidationSupport.validateBufferSizeRemaining(withinRemaining, 2));
        assertException(() -> MarshallingValidationSupport.validateBufferSizeRemaining(withinRemaining, 3),
                ActiveMQUnmarshalEOFException.class, "remaining available data");
    }

    @Test
    public void testPrimitiveValuesRoundTrip() throws Exception {
        ByteArrayOutputStream bytesOut = new ByteArrayOutputStream();
        DataOutputStream dataOut = new DataOutputStream(bytesOut);
        String largeString = repeat("x", Short.MAX_VALUE / 4);

        MarshallingSupport.marshalPrimitive(dataOut, null);
        MarshallingSupport.marshalPrimitive(dataOut, true);
        MarshallingSupport.marshalPrimitive(dataOut, (byte) -12);
        MarshallingSupport.marshalPrimitive(dataOut, '\u03a9');
        MarshallingSupport.marshalPrimitive(dataOut, (short) 1234);
        MarshallingSupport.marshalPrimitive(dataOut, -123456);
        MarshallingSupport.marshalPrimitive(dataOut, 1234567890123L);
        MarshallingSupport.marshalPrimitive(dataOut, 1.25f);
        MarshallingSupport.marshalPrimitive(dataOut, -2.5d);
        MarshallingSupport.marshalPrimitive(dataOut, new byte[] {1, 2, 3});
        MarshallingSupport.marshalPrimitive(dataOut, "short string");
        MarshallingSupport.marshalPrimitive(dataOut, new UTF8Buffer("buffer string"));
        MarshallingSupport.marshalPrimitive(dataOut, largeString);

        DataInputStream dataIn = input(bytesOut.toByteArray());
        for (int i = 0; i < 13; i++) {
            MarshallingValidationSupport.validatePrimitive(dataIn);
        }
        assertEquals(0, dataIn.available());
    }

    @Test
    public void testValidPrimitiveMapIsAccepted() throws Exception {
        Map<String, Object> nested = new HashMap<>();
        nested.put("text", "\u03a9\u4e2d");
        nested.put("big", repeat("\u0800", Short.MAX_VALUE / 4));
        nested.put("emptyMap", new HashMap<String, Object>());
        nested.put("emptyList", new ArrayList<Object>());
        nested.put("list", Arrays.<Object>asList(null, true, (byte) 2, (short) 3, 'x', 4, 5L, 6.5f, 7.5d,
                new byte[] {8, 9}, "inner", repeat("y", Short.MAX_VALUE / 4)));

        Map<String, Object> map = new HashMap<>();
        map.put("nested", nested);
        map.put("bytes", new byte[0]);
        map.put("big", repeat("z", Short.MAX_VALUE));
        map.put("null", null);

        MarshallingValidationSupport.validatePrimitiveMap(marshal(map));
        // a null map
        MarshallingValidationSupport.validatePrimitiveMap(marshal(null));
        MarshallingValidationSupport.validatePrimitiveMap((ByteSequence) null);
    }

    @Test
    public void testMapSizeGreaterThanRemainingIsRejected() throws Exception {
        ByteArrayOutputStream bytesOut = new ByteArrayOutputStream();
        DataOutputStream dataOut = new DataOutputStream(bytesOut);
        // would pre-allocate a map for Integer.MAX_VALUE entries
        dataOut.writeInt(Integer.MAX_VALUE);
        dataOut.writeUTF("key");
        MarshallingSupport.marshalPrimitive(dataOut, "value");

        assertRejected(bytesOut);
    }

    @Test
    public void testKeyLengthGreaterThanRemainingIsRejected() throws Exception {
        ByteArrayOutputStream bytesOut = new ByteArrayOutputStream();
        DataOutputStream dataOut = new DataOutputStream(bytesOut);
        dataOut.writeInt(1);
        dataOut.writeShort(0xFFFF);
        dataOut.write(new byte[] {65, 66});

        assertRejected(bytesOut);
    }

    @Test
    public void testByteArrayLengthGreaterThanRemainingIsRejected() throws Exception {
        assertRejected(mapWithValue(MarshallingSupport.BYTE_ARRAY_TYPE, Integer.MAX_VALUE, new byte[] {1, 2, 3}));
        assertRejected(mapWithValue(MarshallingSupport.BYTE_ARRAY_TYPE, 4, new byte[] {1, 2, 3}));
    }

    @Test
    public void testBigStringLengthGreaterThanRemainingIsRejected() throws Exception {
        assertRejected(mapWithValue(MarshallingSupport.BIG_STRING_TYPE, Integer.MAX_VALUE, new byte[] {65}));

        // nested big strings are read with readUTF8(), which allocates both a byte and a char array
        ByteArrayOutputStream bytesOut = new ByteArrayOutputStream();
        DataOutputStream dataOut = new DataOutputStream(bytesOut);
        dataOut.writeInt(1);
        dataOut.writeUTF("nested");
        dataOut.writeByte(MarshallingSupport.MAP_TYPE);
        dataOut.writeInt(1);
        dataOut.writeUTF("big");
        dataOut.writeByte(MarshallingSupport.BIG_STRING_TYPE);
        dataOut.writeInt(Integer.MAX_VALUE);
        dataOut.write(new byte[] {65});

        assertRejected(bytesOut);
    }

    @Test
    public void testStringLengthGreaterThanRemainingIsRejected() throws Exception {
        ByteArrayOutputStream bytesOut = new ByteArrayOutputStream();
        DataOutputStream dataOut = new DataOutputStream(bytesOut);
        dataOut.writeInt(1);
        dataOut.writeUTF("string");
        dataOut.writeByte(MarshallingSupport.STRING_TYPE);
        dataOut.writeShort(2);
        dataOut.write(new byte[] {65});

        assertRejected(bytesOut);
    }

    @Test
    public void testListSizeGreaterThanRemainingIsRejected() throws Exception {
        assertRejected(mapWithValue(MarshallingSupport.LIST_TYPE, Integer.MAX_VALUE,
                new byte[] {MarshallingSupport.NULL}));
    }

    @Test
    public void testNegativeSizes() throws Exception {
        // negative sizes the unmarshaller can not allocate
        assertRejected(mapWithValue(MarshallingSupport.BYTE_ARRAY_TYPE, -1, new byte[0]));
        assertRejected(mapWithValue(MarshallingSupport.LIST_TYPE, -1, new byte[0]));
        assertRejected(mapWithValue(MarshallingSupport.BIG_STRING_TYPE, -1, new byte[0]));

        // a nested map with a negative size and a nested big string with a negative size are read as null
        MarshallingValidationSupport.validatePrimitiveMap(
                mapWithValue(MarshallingSupport.MAP_TYPE, -1, new byte[0]).toByteSequence());
        ByteArrayOutputStream bytesOut = new ByteArrayOutputStream();
        DataOutputStream dataOut = new DataOutputStream(bytesOut);
        dataOut.writeInt(1);
        dataOut.writeUTF("nested");
        dataOut.writeByte(MarshallingSupport.LIST_TYPE);
        dataOut.writeInt(1);
        dataOut.writeByte(MarshallingSupport.BIG_STRING_TYPE);
        dataOut.writeInt(-1);
        MarshallingValidationSupport.validatePrimitiveMap(bytesOut.toByteSequence());
    }

    @Test
    public void testDefaultMaxDepth() throws Exception {
        // the top level map is at depth 0
        MarshallingValidationSupport.validatePrimitiveMap(nestedMaps(MarshallingValidationSupport.DEFAULT_MAX_DEPTH));

        ByteSequence tooDeep = nestedMaps(MarshallingValidationSupport.DEFAULT_MAX_DEPTH + 1);
        try {
            MarshallingValidationSupport.validatePrimitiveMap(tooDeep);
            fail("Should have thrown exception");
        } catch (ActiveMQUnmarshalEOFException expected) {
            assertEquals("Max unmarshaling depth: 127 exceeded, depth: 128", expected.getMessage());
        }

        // deep enough to overflow the stack of an unbounded recursive unmarshal
        try {
            MarshallingValidationSupport.validatePrimitiveMap(nestedMaps(100000));
            fail("Should have thrown exception");
        } catch (ActiveMQUnmarshalEOFException expected) {
            assertTrue(expected.getMessage().startsWith("Max unmarshaling depth: 127 exceeded"));
        }
    }

    @Test
    public void testTruncatedMapIsRejected() throws Exception {
        Map<String, Object> map = new HashMap<>();
        map.put("key", 42L);
        ByteSequence marshalled = marshal(map);
        marshalled.setLength(marshalled.getLength() - 1);

        try {
            MarshallingValidationSupport.validatePrimitiveMap(marshalled);
            fail("Should have thrown exception");
        } catch (EOFException expected) {
        }
    }

    @Test
    public void testUnmarshalPropertiesException() throws Exception {
        ActiveMQMessage msg = new ActiveMQMessage();
        msg.setProperty("test", "test");
        msg.setProperty("bytes", new byte[] {1, 2, 3});
        Map<String, Object> nested = new HashMap<>();
        nested.put("list", Arrays.<Object>asList("one", 2));
        msg.setProperty("nested", nested);

        // marshal properties and clear unmarshaled state
        msg.beforeMarshall(null);
        msg.clearUnMarshalledState();
        assertNotNull(msg.getMarshalledProperties());
        MarshallingValidationSupport.validateMessage(msg);

        // corrupt the buffer
        writeIntBig(msg.getMarshalledProperties(), 0, 100000);
        assertMessageRejected(msg);

        writeIntBig(msg.getMarshalledProperties(), 0, Integer.MAX_VALUE);
        assertMessageRejected(msg);
    }

    @Test
    public void testUnmarshalMapMessageException() throws Exception {
        ActiveMQMapMessage msg = new ActiveMQMapMessage();
        msg.setString("test", "test");
        msg.setBytes("bytes", new byte[] {1, 2, 3});

        // store and marshal
        msg.storeContentAndClear();
        assertNotNull(msg.getContent());
        MarshallingValidationSupport.validateMessage(msg);

        // corrupt the buffer
        writeIntBig(msg.getContent(), 0, 1000);
        assertMessageRejected(msg);

        writeIntBig(msg.getContent(), 0, Integer.MAX_VALUE);
        assertMessageRejected(msg);
    }

    @Test
    public void testUnmarshalTextMessageException() throws Exception {
        ActiveMQTextMessage msg = new ActiveMQTextMessage();
        msg.setText("content");

        // store and marshal
        msg.storeContentAndClear();
        assertNotNull(msg.getContent());
        MarshallingValidationSupport.validateMessage(msg);

        // corrupt the buffer
        writeIntBig(msg.getContent(), 0, 1000);
        assertMessageRejected(msg);

        // would allocate a byte and a char array of Integer.MAX_VALUE
        writeIntBig(msg.getContent(), 0, Integer.MAX_VALUE);
        assertMessageRejected(msg);
    }

    @Test
    public void testValidateUTF8() throws Exception {
        MarshallingValidationSupport.validateUTF8(writeUTF8(repeat("\u0800", 22000)));
        MarshallingValidationSupport.validateUTF8(writeUTF8(""));
        // null text
        MarshallingValidationSupport.validateUTF8(writeUTF8(null));
        // no length to read
        MarshallingValidationSupport.validateUTF8(new ByteSequence(new byte[0]));

        assertException(() -> MarshallingValidationSupport.validateUTF8(
                new ByteSequence(new byte[] {0, 0, 0, 3, 65})), ActiveMQUnmarshalEOFException.class, REMAINING_ERROR);
    }

    @Test
    public void testUnmarshalStreamMessageException() throws Exception {
        ActiveMQStreamMessage msg = new ActiveMQStreamMessage();
        msg.writeBytes("Test".getBytes());
        msg.writeString(repeat("x", Short.MAX_VALUE));
        msg.writeString("short");
        msg.writeInt(42);
        msg.writeObject(null);
        msg.writeDouble(1.5d);

        // store and marshal
        msg.reset();
        assertNotNull(msg.getContent());
        MarshallingValidationSupport.validateMessage(msg);

        // corrupt the length of the byte array, which follows the type
        writeIntBig(msg.getContent(), 1, 1000000);
        assertMessageRejected(msg);

        writeIntBig(msg.getContent(), 1, Integer.MAX_VALUE);
        assertMessageRejected(msg);
    }

    @Test
    public void testStreamBigStringLengthGreaterThanRemainingIsRejected() throws Exception {
        ByteArrayOutputStream bytesOut = new ByteArrayOutputStream();
        DataOutputStream dataOut = new DataOutputStream(bytesOut);
        MarshallingSupport.marshalInt(dataOut, 1);
        dataOut.writeByte(MarshallingSupport.BIG_STRING_TYPE);
        dataOut.writeInt(Integer.MAX_VALUE);
        dataOut.write(new byte[] {65});

        assertException(() -> MarshallingValidationSupport.validatePrimitiveStream(bytesOut.toByteSequence()),
                ActiveMQUnmarshalEOFException.class, REMAINING_ERROR);
    }

    @Test
    public void testStreamValueStreamMessageCanNotReadIsRejected() throws Exception {
        ByteArrayOutputStream bytesOut = new ByteArrayOutputStream();
        DataOutputStream dataOut = new DataOutputStream(bytesOut);
        MarshallingSupport.marshalInt(dataOut, 1);
        // a stream message can not read a map, so the body can not be read in full
        dataOut.writeByte(MarshallingSupport.MAP_TYPE);
        dataOut.writeInt(Integer.MAX_VALUE);

        assertException(() -> MarshallingValidationSupport.validatePrimitiveStream(bytesOut.toByteSequence()),
                IOException.class, "Unknown stream value type: " + MarshallingSupport.MAP_TYPE);
    }

    @Test
    public void testCompressedContentIsNotValidated() throws Exception {
        ActiveMQTextMessage msg = new ActiveMQTextMessage();
        msg.setText("content");
        msg.storeContentAndClear();
        msg.setCompressed(true);
        writeIntBig(msg.getContent(), 0, Integer.MAX_VALUE);

        // the size of compressed content is only known once inflated
        MarshallingValidationSupport.validateMessage(msg);
    }

    private static void assertRejected(ByteArrayOutputStream bytesOut) throws Exception {
        assertException(() -> MarshallingValidationSupport.validatePrimitiveMap(bytesOut.toByteSequence()),
                ActiveMQUnmarshalEOFException.class, "");
    }

    private static void assertMessageRejected(ActiveMQMessage message) throws Exception {
        assertException(() -> MarshallingValidationSupport.validateMessage(message),
                ActiveMQUnmarshalEOFException.class, "");
    }

    // ByteSequenceData moves the offset of the sequence it writes to, so write through a view
    // to overwrite the int at the given position without moving the message data
    private static void writeIntBig(ByteSequence sequence, int position, int value) throws IOException {
        ByteSequenceData.writeIntBig(new ByteSequence(sequence.getData(), sequence.getOffset() + position,
                sequence.getLength() - position), value);
    }

    private static ByteArrayOutputStream mapWithValue(byte type, int size, byte[] data) throws IOException {
        ByteArrayOutputStream bytesOut = new ByteArrayOutputStream();
        DataOutputStream dataOut = new DataOutputStream(bytesOut);
        dataOut.writeInt(1);
        dataOut.writeUTF("key");
        dataOut.writeByte(type);
        dataOut.writeInt(size);
        dataOut.write(data);
        return bytesOut;
    }

    private static ByteSequence nestedMaps(int depth) throws IOException {
        ByteArrayOutputStream bytesOut = new ByteArrayOutputStream();
        DataOutputStream dataOut = new DataOutputStream(bytesOut);
        for (int i = 0; i < depth; i++) {
            dataOut.writeInt(1);
            dataOut.writeUTF("");
            dataOut.writeByte(MarshallingSupport.MAP_TYPE);
        }
        dataOut.writeInt(0);
        return bytesOut.toByteSequence();
    }

    private static ByteSequence marshal(Map<String, Object> map) throws IOException {
        ByteArrayOutputStream bytesOut = new ByteArrayOutputStream();
        MarshallingSupport.marshalPrimitiveMap(map, new DataOutputStream(bytesOut));
        return bytesOut.toByteSequence();
    }

    private static ByteSequence writeUTF8(String value) throws IOException {
        ByteArrayOutputStream bytesOut = new ByteArrayOutputStream();
        MarshallingSupport.writeUTF8(new DataOutputStream(bytesOut), value);
        return bytesOut.toByteSequence();
    }

    private static DataInputStream input(byte[] bytes) {
        return new DataInputStream(new ByteArrayInputStream(bytes));
    }

    private static String repeat(String value, int count) {
        StringBuilder builder = new StringBuilder(value.length() * count);
        for (int i = 0; i < count; i++) {
            builder.append(value);
        }
        return builder.toString();
    }

    private static void assertException(ThrowableRunnable runnable, Class<? extends Exception> type,
            String error) throws Exception {
        try {
            runnable.run();
            fail("Should have thrown exception");
        } catch (Exception e) {
            assertTrue("Unexpected exception " + e, type.isInstance(e));
            assertTrue("Unexpected message " + e.getMessage(), e.getMessage().contains(error));
        }
    }

    private interface ThrowableRunnable {
        void run() throws Exception;
    }
}
