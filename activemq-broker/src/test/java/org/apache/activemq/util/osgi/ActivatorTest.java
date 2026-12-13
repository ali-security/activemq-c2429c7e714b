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
package org.apache.activemq.util.osgi;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.util.Collections;

import org.apache.activemq.transport.tcp.TcpTransportFactory;
import org.apache.activemq.util.FactoryFinder;
import org.apache.activemq.util.FactoryFinder.ObjectFactory;
import org.apache.activemq.util.FactoryFinderPathTraversalTest.TraversalTarget;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.osgi.framework.Bundle;
import org.osgi.framework.BundleContext;
import org.osgi.framework.wiring.BundleWiring;

/**
 * Verifies that the OSGi {@link Activator}, which replaces the FactoryFinder
 * object factory, does not resolve service paths that escape the service
 * directory.
 */
public class ActivatorTest {

    private static final String TRANSPORT_PATH = "META-INF/services/org/apache/activemq/transport/";
    private static final String TRAVERSAL_KEY = "../test/traversal-target";
    private static final String ESCAPES_MESSAGE = "Provided key escapes the FactoryFinder configured directory";

    private ObjectFactory originalObjectFactory;
    private Bundle bundle;
    private BundleContext bundleContext;
    private Activator activator;

    @Before
    public void setUp() throws Exception {
        originalObjectFactory = FactoryFinder.getObjectFactory();

        final ClassLoader loader = ActivatorTest.class.getClassLoader();
        final BundleWiring wiring = proxy(BundleWiring.class, new InvocationHandler() {
            @Override
            public Object invoke(Object proxy, Method method, Object[] args) throws Throwable {
                if (method.getName().equals("getCapabilities") || method.getName().equals("getRequiredWires")) {
                    return Collections.emptyList();
                }
                return handleObjectMethod(proxy, method, args);
            }
        });
        // a bundle that resolves resources and classes through the test class path
        bundle = proxy(Bundle.class, new InvocationHandler() {
            @Override
            public Object invoke(Object proxy, Method method, Object[] args) throws Throwable {
                switch (method.getName()) {
                    case "getBundleId":
                        return 1L;
                    case "getState":
                        return Bundle.ACTIVE;
                    case "adapt":
                        return wiring;
                    case "getResource":
                        return loader.getResource((String) args[0]);
                    case "loadClass":
                        return loader.loadClass((String) args[0]);
                    default:
                        return handleObjectMethod(proxy, method, args);
                }
            }
        });
        bundleContext = proxy(BundleContext.class, new InvocationHandler() {
            @Override
            public Object invoke(Object proxy, Method method, Object[] args) throws Throwable {
                switch (method.getName()) {
                    case "getBundle":
                        return bundle;
                    case "getBundles":
                        return new Bundle[] {bundle};
                    case "addBundleListener":
                    case "removeBundleListener":
                        return null;
                    default:
                        return handleObjectMethod(proxy, method, args);
                }
            }
        });

        activator = new Activator();
        activator.start(bundleContext);
    }

    @After
    public void tearDown() throws Exception {
        try {
            activator.stop(bundleContext);
        } finally {
            FactoryFinder.setObjectFactory(originalObjectFactory);
        }
    }

    @Test
    public void testCreate() throws Exception {
        assertSame(activator, FactoryFinder.getObjectFactory());
        assertTrue(activator.create(TRANSPORT_PATH + "tcp") instanceof TcpTransportFactory);
    }

    @Test
    public void testPathTraversal() throws Exception {
        // the bundle can resolve the escaped path, so the path must be rejected
        assertNotNull(bundle.getResource(TRANSPORT_PATH + TRAVERSAL_KEY));
        final int instances = TraversalTarget.INSTANCES.get();

        assertEscapeRejected(TRANSPORT_PATH + TRAVERSAL_KEY);
        assertEscapeRejected(TRANSPORT_PATH + "..");
        assertEscapeRejected(TRANSPORT_PATH + "..\\test\\traversal-target");

        assertEquals(instances, TraversalTarget.INSTANCES.get());
    }

    // The activator is the object factory of every FactoryFinder while it is
    // active, so their keys can not escape the service directory either
    @Test
    public void testFactoryFinderPathTraversal() throws Exception {
        final int instances = TraversalTarget.INSTANCES.get();
        FactoryFinder finder = new FactoryFinder(TRANSPORT_PATH);

        try {
            finder.newInstance(TRAVERSAL_KEY);
            fail("should have failed");
        } catch (InstantiationException e) {
            assertEquals(ESCAPES_MESSAGE, e.getMessage());
        }
        assertEquals(instances, TraversalTarget.INSTANCES.get());

        assertTrue(finder.newInstance("tcp") instanceof TcpTransportFactory);
    }

    private void assertEscapeRejected(String path) throws Exception {
        try {
            activator.create(path);
            fail("should have failed for " + path);
        } catch (InstantiationException e) {
            assertEquals(ESCAPES_MESSAGE, e.getMessage());
        }
    }

    private static Object handleObjectMethod(Object proxy, Method method, Object[] args) {
        switch (method.getName()) {
            case "hashCode":
                return System.identityHashCode(proxy);
            case "equals":
                return proxy == args[0];
            case "toString":
                return "test-" + method.getDeclaringClass().getSimpleName();
            default:
                throw new UnsupportedOperationException(method.getName());
        }
    }

    private static <T> T proxy(Class<T> type, InvocationHandler handler) {
        return type.cast(Proxy.newProxyInstance(ActivatorTest.class.getClassLoader(), new Class<?>[] {type}, handler));
    }
}
