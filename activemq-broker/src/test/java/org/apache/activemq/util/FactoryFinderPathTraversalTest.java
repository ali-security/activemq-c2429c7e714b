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

import java.io.IOException;
import java.net.URI;
import java.util.concurrent.atomic.AtomicInteger;

import javax.net.ServerSocketFactory;

import org.apache.activemq.broker.BrokerFactory;
import org.apache.activemq.broker.DefaultBrokerFactory;
import org.apache.activemq.broker.PropertiesBrokerFactory;
import org.apache.activemq.broker.region.group.CachedMessageGroupMapFactory;
import org.apache.activemq.broker.region.group.GroupFactoryFinder;
import org.apache.activemq.broker.region.group.MessageGroupHashBucketFactory;
import org.apache.activemq.broker.region.group.SimpleMessageGroupMapFactory;
import org.apache.activemq.openwire.OpenWireFormatFactory;
import org.apache.activemq.transport.LogWriter;
import org.apache.activemq.transport.auto.AutoTcpTransportServer;
import org.apache.activemq.transport.logwriters.CustomLogWriter;
import org.apache.activemq.transport.logwriters.DefaultLogWriter;
import org.apache.activemq.transport.tcp.TcpTransportFactory;
import org.junit.Test;

/**
 * Verifies that the keys used by the broker to look up service implementations
 * can not escape the configured service directory and instantiate a class named
 * by another properties file on the classpath.
 *
 * The file META-INF/services/org/apache/activemq/test/traversal-target is a
 * test resource that lives outside of every service directory and names
 * {@link TraversalTarget}, so a successful traversal would instantiate it.
 */
public class FactoryFinderPathTraversalTest {

    private static final String SERVICES_PATH = "META-INF/services/org/apache/activemq/";
    private static final String TRAVERSAL_KEY = "../test/traversal-target";
    private static final String SEPARATORS_MESSAGE = "Provided key may not contain path separators";
    private static final String ESCAPES_MESSAGE = "Provided key escapes the FactoryFinder configured directory";

    @Test
    public void testBrokerFactoryPathTraversal() throws Exception {
        assertTraversalTargetReachable(SERVICES_PATH + "broker/", TRAVERSAL_KEY);
        final int instances = TraversalTarget.INSTANCES.get();

        try {
            BrokerFactory.createBrokerFactoryHandler(TRAVERSAL_KEY);
            fail("should have failed");
        } catch (IOException e) {
            assertRejected(e, SEPARATORS_MESSAGE);
        }
        try {
            BrokerFactory.createBrokerFactoryHandler("..");
            fail("should have failed");
        } catch (IOException e) {
            assertRejected(e, ESCAPES_MESSAGE);
        }
        assertEquals(instances, TraversalTarget.INSTANCES.get());

        // keys that stay inside of the directory still work
        assertTrue(BrokerFactory.createBrokerFactoryHandler("broker") instanceof DefaultBrokerFactory);
        assertTrue(BrokerFactory.createBrokerFactoryHandler("properties") instanceof PropertiesBrokerFactory);
    }

    @Test
    public void testGroupFactoryFinderPathTraversal() throws Exception {
        assertTraversalTargetReachable(SERVICES_PATH + "groups/", TRAVERSAL_KEY);
        final int instances = TraversalTarget.INSTANCES.get();

        try {
            GroupFactoryFinder.createMessageGroupMapFactory(TRAVERSAL_KEY);
            fail("should have failed");
        } catch (IOException e) {
            assertRejected(e, SEPARATORS_MESSAGE);
        }
        try {
            GroupFactoryFinder.createMessageGroupMapFactory(TRAVERSAL_KEY + "?cacheSize=10");
            fail("should have failed");
        } catch (IOException e) {
            assertRejected(e, SEPARATORS_MESSAGE);
        }
        try {
            GroupFactoryFinder.createMessageGroupMapFactory("..");
            fail("should have failed");
        } catch (IOException e) {
            assertRejected(e, ESCAPES_MESSAGE);
        }
        assertEquals(instances, TraversalTarget.INSTANCES.get());

        // keys that stay inside of the directory still work
        assertTrue(GroupFactoryFinder.createMessageGroupMapFactory("cached") instanceof CachedMessageGroupMapFactory);
        assertTrue(GroupFactoryFinder.createMessageGroupMapFactory("simple") instanceof SimpleMessageGroupMapFactory);
        assertTrue(GroupFactoryFinder.createMessageGroupMapFactory("bucket") instanceof MessageGroupHashBucketFactory);
        CachedMessageGroupMapFactory cached =
                (CachedMessageGroupMapFactory) GroupFactoryFinder.createMessageGroupMapFactory("cached?cacheSize=10");
        assertEquals(10, cached.getCacheSize());
    }

    @Test
    public void testAutoTransportWireFormatPathTraversal() throws Exception {
        assertTraversalTargetReachable(SERVICES_PATH + "wireformat/", TRAVERSAL_KEY);
        final int instances = TraversalTarget.INSTANCES.get();
        AutoTcpTransportServer server = createAutoServer();

        try {
            server.findWireFormatFactory(TRAVERSAL_KEY, null);
            fail("should have failed");
        } catch (IOException e) {
            assertRejected(e, SEPARATORS_MESSAGE);
        }
        try {
            server.findWireFormatFactory("..", null);
            fail("should have failed");
        } catch (IOException e) {
            assertRejected(e, ESCAPES_MESSAGE);
        }
        assertEquals(instances, TraversalTarget.INSTANCES.get());

        // keys that stay inside of the directory still work
        assertTrue(server.findWireFormatFactory("default", null) instanceof OpenWireFormatFactory);
    }

    @Test
    public void testAutoTransportTransportFactoryPathTraversal() throws Exception {
        assertTraversalTargetReachable(SERVICES_PATH + "transport/", TRAVERSAL_KEY);
        final int instances = TraversalTarget.INSTANCES.get();
        AutoTcpTransportServer server = createAutoServer();

        try {
            server.findTransportFactory(TRAVERSAL_KEY, null);
            fail("should have failed");
        } catch (IOException e) {
            assertRejected(e, SEPARATORS_MESSAGE);
        }
        try {
            server.findTransportFactory("..", null);
            fail("should have failed");
        } catch (IOException e) {
            assertRejected(e, ESCAPES_MESSAGE);
        }
        assertEquals(instances, TraversalTarget.INSTANCES.get());

        // keys that stay inside of the directory still work, an empty scheme means tcp
        assertTrue(server.findTransportFactory("", null) instanceof TcpTransportFactory);
    }

    @Test
    public void testLogWriterFinderPathTraversal() throws Exception {
        final String logWritersPath = SERVICES_PATH + "transport/logwriters/";
        final String traversalKey = "../" + TRAVERSAL_KEY;
        assertTraversalTargetReachable(logWritersPath, traversalKey);
        final int instances = TraversalTarget.INSTANCES.get();
        LogWriterFinder finder = new LogWriterFinder(logWritersPath);

        try {
            finder.newInstance(traversalKey);
            fail("should have failed");
        } catch (InstantiationException e) {
            assertEquals(SEPARATORS_MESSAGE, e.getMessage());
        }
        try {
            finder.newInstance("..\\..\\test\\traversal-target");
            fail("should have failed");
        } catch (InstantiationException e) {
            assertEquals(SEPARATORS_MESSAGE, e.getMessage());
        }
        try {
            finder.newInstance("..");
            fail("should have failed");
        } catch (InstantiationException e) {
            assertEquals(ESCAPES_MESSAGE, e.getMessage());
        }
        assertEquals(instances, TraversalTarget.INSTANCES.get());

        // keys that stay inside of the directory still work
        assertTrue(finder.newInstance("default") instanceof DefaultLogWriter);
        assertTrue(finder.newInstance("custom") instanceof CustomLogWriter);
    }

    // A service file inside of the directory that names a class which is not a
    // LogWriter must not get the class instantiated
    @Test
    public void testLogWriterFinderInterfaceMismatch() throws Exception {
        final int instances = TraversalTarget.INSTANCES.get();
        LogWriterFinder finder = new LogWriterFinder(SERVICES_PATH + "transport/logwriters/");

        for (int i = 0; i < 2; i++) {
            try {
                finder.newInstance("test-invalid");
                fail("should have failed");
            } catch (InstantiationException e) {
                assertTrue(e.getMessage(), e.getMessage().contains(TraversalTarget.class.getName()
                        + " is not assignable to interface " + LogWriter.class.getName()));
            }
        }
        assertEquals(instances, TraversalTarget.INSTANCES.get());
    }

    private static AutoTcpTransportServer createAutoServer() throws Exception {
        return new AutoTcpTransportServer(new TcpTransportFactory(), new URI("auto://localhost:0"),
                ServerSocketFactory.getDefault(), null, null);
    }

    // Make sure the unvalidated lookup of path + key really resolves the test
    // resource, otherwise the traversal tests would pass without a fix
    private static void assertTraversalTargetReachable(String path, String key) {
        ClassLoader loader = Thread.currentThread().getContextClassLoader();
        if (loader == null) {
            loader = FactoryFinderPathTraversalTest.class.getClassLoader();
        }
        assertNotNull("traversal target should be reachable through " + path + key,
                loader.getResource(path + key));
    }

    private static void assertRejected(IOException e, String message) {
        Throwable cause = e.getCause();
        assertTrue("unexpected cause: " + cause, cause instanceof InstantiationException);
        assertEquals(message, cause.getMessage());
    }

    /**
     * Counts its instances so the tests can verify a traversal never
     * instantiated it.
     */
    public static class TraversalTarget {
        public static final AtomicInteger INSTANCES = new AtomicInteger();

        public TraversalTarget() {
            INSTANCES.incrementAndGet();
        }
    }
}
