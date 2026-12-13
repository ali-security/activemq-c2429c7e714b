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
package org.apache.activemq.transport.nio;

import java.io.IOException;
import java.net.Socket;
import java.net.URI;
import java.net.URISyntaxException;
import java.nio.ByteBuffer;

import javax.net.ServerSocketFactory;
import javax.net.ssl.SSLEngine;

import org.apache.activemq.transport.tcp.TcpTransport;
import org.apache.activemq.transport.tcp.TcpTransport.InitBuffer;
import org.apache.activemq.transport.tcp.TcpTransportServer;
import org.apache.activemq.wireformat.WireFormat;

/**
 * NIO SSL transport factory used by the broker when binding nio+ssl://
 * connectors. Accepted connections use a {@link BrokerNIOSSLTransport} so
 * handshake updates requested by clients are processed. Outbound connections
 * are created exactly as by {@link NIOSSLTransportFactory}.
 *
 * @see <a href="https://www.cve.org/CVERecord?id=CVE-2026-39304">CVE-2026-39304</a>
 */
public class BrokerNIOSSLTransportFactory extends NIOSSLTransportFactory {

    @Override
    protected TcpTransportServer createTcpTransportServer(URI location, ServerSocketFactory serverSocketFactory) throws IOException, URISyntaxException {
        return new BrokerNIOSSLTransportServer(context, this, location, serverSocketFactory);
    }

    @Override
    public TcpTransport createTransport(WireFormat wireFormat, Socket socket,
            SSLEngine engine, InitBuffer initBuffer, ByteBuffer inputBuffer)
            throws IOException {
        return new BrokerNIOSSLTransport(wireFormat, socket, engine, initBuffer, inputBuffer);
    }
}
