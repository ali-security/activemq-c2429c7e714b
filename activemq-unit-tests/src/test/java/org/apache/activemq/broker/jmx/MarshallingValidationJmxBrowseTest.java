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
package org.apache.activemq.broker.jmx;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

import java.util.List;

import javax.jms.MapMessage;
import javax.jms.MessageProducer;
import javax.jms.Session;
import javax.jms.TextMessage;
import javax.management.ObjectName;
import javax.management.openmbean.CompositeData;

import org.apache.activemq.ActiveMQConnection;
import org.apache.activemq.ActiveMQConnectionFactory;
import org.apache.activemq.broker.BrokerService;
import org.apache.activemq.command.ActiveMQMapMessage;
import org.apache.activemq.command.ActiveMQQueue;
import org.apache.activemq.command.ActiveMQTextMessage;
import org.apache.activemq.util.ByteSequenceData;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

/**
 * Corrupt messages, whose marshalled properties or body declare sizes greater than the data
 * they hold, must not be unmarshalled when the queue is browsed through JMX, and must not
 * fail the browse of the readable messages.
 */
public class MarshallingValidationJmxBrowseTest {

    private static final int CORRUPT_SIZE = 1024 * 1024;

    private BrokerService broker;
    private String connectUri;
    private final ActiveMQQueue queue = new ActiveMQQueue("MarshallingValidationJmxBrowseTest");

    @Before
    public void setUp() throws Exception {
        broker = new BrokerService();
        broker.setBrokerName("localhost");
        broker.setPersistent(false);
        broker.setUseJmx(true);
        broker.setAdvisorySupport(false);
        broker.getManagementContext().setCreateConnector(false);
        // the messages must be received marshalled, as a remote client sends them
        connectUri = broker.addConnector("tcp://localhost:0").getPublishableConnectString();
        broker.start();
        broker.waitUntilStarted();
    }

    @After
    public void tearDown() throws Exception {
        if (broker != null) {
            broker.stop();
            broker.waitUntilStopped();
        }
    }

    @Test(timeout = 60000)
    public void testBrowseSkipsCorruptMessages() throws Exception {
        ActiveMQConnection connection = (ActiveMQConnection) new ActiveMQConnectionFactory(connectUri).createConnection();
        try {
            Session session = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
            MessageProducer producer = session.createProducer(queue);
            for (int i = 0; i < 2; i++) {
                TextMessage good = session.createTextMessage("good" + i);
                good.setStringProperty("valid", "true");
                producer.send(good);

                // corrupt the size of the property map
                ActiveMQTextMessage corruptProperties = (ActiveMQTextMessage) session.createTextMessage("corrupt properties");
                corruptProperties.setStringProperty("valid", "false");
                corruptProperties.beforeMarshall(null);
                ByteSequenceData.writeIntBig(corruptProperties.getMarshalledProperties(), CORRUPT_SIZE);
                producer.send(corruptProperties);

                // corrupt the length of the text
                ActiveMQTextMessage corruptText = (ActiveMQTextMessage) session.createTextMessage("corrupt text");
                corruptText.storeContentAndClear();
                ByteSequenceData.writeIntBig(corruptText.getContent(), CORRUPT_SIZE);
                producer.send(corruptText);

                // corrupt the size of the map body
                MapMessage map = session.createMapMessage();
                map.setString("id", "corrupt map");
                ActiveMQMapMessage corruptMap = (ActiveMQMapMessage) map;
                corruptMap.storeContentAndClear();
                ByteSequenceData.writeIntBig(corruptMap.getContent(), CORRUPT_SIZE);
                producer.send(corruptMap);
            }
        } finally {
            connection.close();
        }

        ObjectName queueViewName = new ObjectName("org.apache.activemq:type=Broker,brokerName=localhost,"
                + "destinationType=Queue,destinationName=" + queue.getPhysicalName());
        QueueViewMBean queueView = (QueueViewMBean) broker.getManagementContext()
                .newProxyInstance(queueViewName, QueueViewMBean.class, true);

        // the corrupt messages are accepted and stored
        assertEquals(8, queueView.getQueueSize());

        assertGoodMessages(queueView.browse());
        assertEquals(2, queueView.browseAsTable().size());
        List<?> messages = queueView.browseMessages();
        assertEquals(2, messages.size());

        // the corrupt properties are not unmarshalled by a selector
        assertGoodMessages(queueView.browse("valid = 'true'"));
        assertEquals(2, queueView.browseAsTable("valid = 'true'").size());
        assertEquals(2, queueView.browseMessages("valid = 'true'").size());

        // a selector that matches the corrupt bodies still does not return them
        assertGoodMessages(queueView.browse("JMSPriority >= 0"));
        assertEquals(2, queueView.browseAsTable("JMSPriority >= 0").size());

        // a selector does not match the corrupt properties, rather than failing the operation
        assertEquals(0, queueView.removeMatchingMessages("valid = 'none'"));
        assertEquals(8, queueView.getQueueSize());
    }

    private static void assertGoodMessages(CompositeData[] browsed) {
        assertEquals(2, browsed.length);
        for (CompositeData data : browsed) {
            assertTrue((String) data.get(CompositeDataConstants.MESSAGE_TEXT),
                    ((String) data.get(CompositeDataConstants.MESSAGE_TEXT)).startsWith("good"));
        }
    }
}
