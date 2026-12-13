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

import java.io.EOFException;
import java.io.IOException;
import java.net.Socket;
import java.net.URI;
import java.net.UnknownHostException;
import java.nio.ByteBuffer;

import javax.net.SocketFactory;
import javax.net.ssl.SSLEngine;
import javax.net.ssl.SSLEngineResult;

import org.apache.activemq.util.IOExceptionSupport;
import org.apache.activemq.wireformat.WireFormat;

/**
 * Broker side NIO SSL transport that processes handshake updates requested by
 * the peer after the initial handshake (TLSv1.2 renegotiation and TLSv1.3
 * KeyUpdate messages) while reading, so the connection can not be stalled in
 * NEED_TASK / NEED_WRAP and the SSLEngine can not accumulate pending updates.
 *
 * @see <a href="https://www.cve.org/CVERecord?id=CVE-2026-39304">CVE-2026-39304</a>
 */
public class BrokerNIOSSLTransport extends NIOSSLTransport {

    public BrokerNIOSSLTransport(WireFormat wireFormat, SocketFactory socketFactory, URI remoteLocation, URI localLocation) throws UnknownHostException, IOException {
        super(wireFormat, socketFactory, remoteLocation, localLocation);
    }

    public BrokerNIOSSLTransport(WireFormat wireFormat, Socket socket, SSLEngine engine, InitBuffer initBuffer,
            ByteBuffer inputBuffer) throws IOException {
        super(wireFormat, socket, engine, initBuffer, inputBuffer);
    }

    @Override
    public void serviceRead() {
        try {
            if (handshakeInProgress) {
                doHandshake();
            }

            doOpenWireInit();

            ByteBuffer plain = ByteBuffer.allocate(sslSession.getApplicationBufferSize());
            plain.position(plain.limit());

            while (true) {
                if (!plain.hasRemaining()) {
                    int readCount = secureRead(plain);

                    /*
                     * 1) If data is read, continue below to the processCommand() call
                     *    and handle processing the data in the buffer. This takes priority
                     *    and some handshake status updates (like NEED_WRAP) can be handled
                     *    concurrently with application data (like TLSv1.3 key updates)
                     *    when the broker sends data to a client.
                     *
                     * 2) If no data is read, it's possible that the connection is waiting
                     *    for us to process a handshake update (either KeyUpdate for
                     *    TLS1.3 or renegotiation for TLSv1.2) so we need to check and process
                     *    any handshake updates. If the handshake status was updated,
                     *    we want to continue and loop again to recheck if we can now read new
                     *    application data into the buffer after processing the updates.
                     *
                     * 3) If no data is read, and no handshake update is needed, then we
                     *    are finished and can break.
                     */
                    if (readCount == 0 && !handleHandshakeUpdate()) {
                        break;
                    }

                    // channel is closed, cleanup
                    if (readCount == -1) {
                        onException(new EOFException());
                        selection.close();
                        break;
                    }

                    receiveCounter += readCount;
                }

                // Try and process commands if there is any data in plain if status is OK.
                // Handshake renegotiation can happen concurrently with application data reads,
                // so it's possible to have data in the buffer that needs processing even if the
                // handshake status indicates NEED_UNWRAP
                if (status == SSLEngineResult.Status.OK && plain.hasRemaining()) {
                    processCommand(plain);
                }
            }
        } catch (IOException e) {
            onException(e);
        } catch (Throwable e) {
            onException(IOExceptionSupport.create(e));
        }
    }

    /**
     * Checks if the connection is waiting for the broker to process an update
     * to continue with handshaking and processes the necessary updates
     *
     * @return True if the handshake status was updated
     * @throws IOException if an error occurs during processing
     */
    protected boolean handleHandshakeUpdate() throws IOException {
        switch (handshakeStatus) {
            // For NEED_WRAP, call write with a 0 size buffer which will flush any
            // pending handshaking updates even if there is no application data to write
            case NEED_WRAP:
                ((NIOOutputStream) buffOut).write(ByteBuffer.allocate(0));
                handshakeStatus = sslEngine.getHandshakeStatus();
                return true;
            // For NEED_TASK, process any outstanding tasks needed to continue the
            // handshake negotiation
            case NEED_TASK:
                Runnable task;
                while ((task = sslEngine.getDelegatedTask()) != null) {
                    task.run();
                }
                handshakeStatus = sslEngine.getHandshakeStatus();
                return true;
            // We need to update the session when finished, and then
            // we can update the handshake status which will advance to
            // NOT_HANDSHAKING before we continue and try and read
            // more data
            case FINISHED:
                sslSession = sslEngine.getSession();
                handshakeStatus = sslEngine.getHandshakeStatus();
                return true;
            default:
                return false;
        }
    }
}
