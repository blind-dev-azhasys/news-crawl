/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.commoncrawl.stormcrawler.news;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;
import org.apache.storm.task.OutputCollector;
import org.apache.storm.task.TopologyContext;
import org.apache.storm.tuple.Tuple;
import org.apache.storm.tuple.Values;
import org.apache.stormcrawler.Metadata;
import org.junit.Before;
import org.junit.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;

public class XmlContentBoltTest {

    @Mock private OutputCollector collector;
    @Mock private TopologyContext context;
    @Mock private Tuple tuple;

    private XmlContentBolt bolt;

    @Before
    public void setUp() {
        MockitoAnnotations.openMocks(this);
        bolt = new XmlContentBolt();
        Map<String, Object> conf = new HashMap<>();
        bolt.prepare(conf, context, collector);
    }

    @Test
    public void testHtmlConvertedToXmlAndContentTypeUpdated() {
        String url = "https://example.org/article";
        String html = "<html><head><title>Hello</title></head><body><p>World</p></body></html>";
        Metadata metadata = new Metadata();
        metadata.setValue("content-type", "text/html; charset=utf-8");

        when(tuple.getStringByField("url")).thenReturn(url);
        when(tuple.getBinaryByField("content"))
                .thenReturn(html.getBytes(StandardCharsets.UTF_8));
        when(tuple.getValueByField("metadata")).thenReturn(metadata);

        bolt.execute(tuple);

        ArgumentCaptor<Values> captor = ArgumentCaptor.forClass(Values.class);
        verify(collector).emit(eq(tuple), captor.capture());
        verify(collector).ack(tuple);

        Values values = captor.getValue();
        assertEquals(url, values.get(0));
        byte[] out = (byte[]) values.get(1);
        String xml = new String(out, StandardCharsets.UTF_8);
        assertTrue("output should be XML", xml.contains("<?xml"));
        assertTrue("paragraph should be preserved", xml.contains("<p>World</p>"));
        assertEquals(
                "content-type should be updated",
                "application/xhtml+xml",
                metadata.getFirstValue("content-type"));
    }

    @Test
    public void testNonHtmlPassedThrough() {
        String url = "https://example.org/image.png";
        byte[] content = new byte[] {0x01, 0x02, 0x03};
        Metadata metadata = new Metadata();
        metadata.setValue("content-type", "image/png");

        when(tuple.getStringByField("url")).thenReturn(url);
        when(tuple.getBinaryByField("content")).thenReturn(content);
        when(tuple.getValueByField("metadata")).thenReturn(metadata);

        bolt.execute(tuple);

        ArgumentCaptor<Values> captor = ArgumentCaptor.forClass(Values.class);
        verify(collector).emit(eq(tuple), captor.capture());
        verify(collector).ack(tuple);

        Values values = captor.getValue();
        assertEquals(url, values.get(0));
        assertArrayEquals(content, (byte[]) values.get(1));
        assertEquals("image/png", metadata.getFirstValue("content-type"));
    }
}
