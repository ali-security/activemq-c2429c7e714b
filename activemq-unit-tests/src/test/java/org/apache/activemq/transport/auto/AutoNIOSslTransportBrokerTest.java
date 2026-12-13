/**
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
package org.apache.activemq.transport.auto;

import java.io.DataInputStream;
import java.io.OutputStream;
import java.net.URI;
import java.net.URISyntaxException;

import javax.net.ssl.SSLSocket;
import javax.net.ssl.SSLSocketFactory;
import junit.framework.Test;
import junit.textui.TestRunner;

import org.apache.activemq.broker.TransportConnector;
import org.apache.activemq.command.WireFormatInfo;
import org.apache.activemq.openwire.OpenWireFormat;
import org.apache.activemq.openwire.OpenWireFormatFactory;
import org.apache.activemq.transport.TransportBrokerTestSupport;
import org.apache.activemq.util.ByteSequence;
import org.apache.activemq.util.Wait;

public class AutoNIOSslTransportBrokerTest extends TransportBrokerTestSupport {

    public static final String KEYSTORE_TYPE = "jks";
    public static final String PASSWORD = "password";
    public static final String SERVER_KEYSTORE = "src/test/resources/server.keystore";
    public static final String TRUST_KEYSTORE = "src/test/resources/client.keystore";

    @Override
    protected String getBindLocation() {
        return "auto+nio+ssl://localhost:0?transport.soWriteTimeout=20000";
    }

    @Override
    protected URI getBindURI() throws URISyntaxException {
        String uri = "auto+nio+ssl://localhost:0?soWriteTimeout=20000";
        uri = enabledProtocols != null ? uri + "&socket.enabledProtocols=" + enabledProtocols : uri;
        return new URI(uri);
    }

    @Override
    protected void setUp() throws Exception {
        System.setProperty("javax.net.ssl.trustStore", TRUST_KEYSTORE);
        System.setProperty("javax.net.ssl.trustStorePassword", PASSWORD);
        System.setProperty("javax.net.ssl.trustStoreType", KEYSTORE_TYPE);
        System.setProperty("javax.net.ssl.keyStore", SERVER_KEYSTORE);
        System.setProperty("javax.net.ssl.keyStorePassword", PASSWORD);
        System.setProperty("javax.net.ssl.keyStoreType", KEYSTORE_TYPE);

        maxWait = 10000;
        super.setUp();
    }

    public void testSslHandshakeRenegotiationTlsv12() throws Exception {
        testSslHandshakeRenegotiation("TLSv1.2");
    }

    // Renegotiate while the broker is still detecting the protocol (fewer than
    // the 8 bytes needed for detection received). The broker must process the
    // handshake update, finish detecting OpenWire and answer the client instead
    // of stalling the connection.
    public void testSslHandshakeRenegotiationDuringProtocolDetectionTlsv12() throws Exception {
        int port = connector.getServer().getConnectURI().getPort();
        SSLSocket socket = (SSLSocket) SSLSocketFactory.getDefault().createSocket("localhost", port);
        try {
            socket.setEnabledProtocols(new String[] {"TLSv1.2"});
            socket.setSoTimeout(20000);
            socket.startHandshake();
            assertEquals("TLSv1.2", socket.getSession().getProtocol());

            OpenWireFormat format = (OpenWireFormat) new OpenWireFormatFactory().createWireFormat();
            ByteSequence wireFormatInfo = format.marshal(format.getPreferedWireFormatInfo());
            assertTrue(wireFormatInfo.getLength() > 8);

            // Send only part of the OpenWire header so protocol detection can not complete
            OutputStream out = socket.getOutputStream();
            out.write(wireFormatInfo.getData(), wireFormatInfo.getOffset(), 4);
            out.flush();
            Thread.sleep(1000);

            // Renegotiate while the broker is still detecting the protocol
            socket.startHandshake();
            Thread.sleep(2000);

            // Send the rest of the header
            out.write(wireFormatInfo.getData(), wireFormatInfo.getOffset() + 4, wireFormatInfo.getLength() - 4);
            out.flush();

            // The broker must detect OpenWire and answer with its WireFormatInfo
            Object response = format.unmarshal(new DataInputStream(socket.getInputStream()));
            assertTrue("Unexpected response " + response, response instanceof WireFormatInfo);

            // the connection is registered once the broker transport has started
            final TransportConnector brokerConnector = broker.getTransportConnectorByScheme(getBindURI().getScheme());
            assertTrue(Wait.waitFor(() -> !brokerConnector.getConnections().isEmpty(), 10000, 10));
            checkHandshakeStatusAdvances(socket);
        } finally {
            socket.close();
        }
    }

    public static Test suite() {
        return suite(AutoNIOSslTransportBrokerTest.class);
    }

    public static void main(String[] args) {
        TestRunner.run(suite());
    }


}
