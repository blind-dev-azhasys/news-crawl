/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to you under the Apache License, Version 2.0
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

package org.commoncrawl.stormcrawler.news;

import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import org.apache.storm.task.OutputCollector;
import org.apache.storm.task.TopologyContext;
import org.apache.storm.topology.base.BaseRichBolt;
import org.apache.storm.topology.OutputFieldsDeclarer;
import org.apache.storm.tuple.Fields;
import org.apache.storm.tuple.Tuple;
import org.apache.storm.tuple.Values;
import org.apache.stormcrawler.Metadata;
import org.apache.stormcrawler.util.CharsetIdentification;
import org.apache.stormcrawler.util.ConfUtils;
import org.jsoup.Jsoup;
import org.jsoup.nodes.Document;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Converts HTML response bodies to XHTML5 before they are written to WARC.
 *
 * <p>The bolt sits between the parser and the {@code WARCHdfsBolt}. For HTML
 * pages it parses the body with JSoup and serialises it as XML; other content
 * types are passed through unchanged. The WARC record then stores XML instead
 * of raw HTML.
 */
public class XmlContentBolt extends BaseRichBolt {

    private static final Logger LOG = LoggerFactory.getLogger(XmlContentBolt.class);

    private static final String DETECT_CHARSET_MAXLENGTH = "detect.charset.maxlength";
    private static final int DEFAULT_MAXLENGTH = 10000;

    private OutputCollector collector;
    private int maxLengthCharsetDetection;

    @Override
    public void prepare(
            @SuppressWarnings("rawtypes") Map conf,
            TopologyContext context,
            OutputCollector collector) {
        this.collector = collector;
        this.maxLengthCharsetDetection =
                ConfUtils.getInt(conf, DETECT_CHARSET_MAXLENGTH, DEFAULT_MAXLENGTH);
    }

    @Override
    public void execute(Tuple tuple) {
        String url = tuple.getStringByField("url");
        byte[] content = tuple.getBinaryByField("content");
        Metadata metadata = (Metadata) tuple.getValueByField("metadata");

        byte[] output = content;
        if (content != null && content.length > 0 && isHtml(metadata)) {
            try {
                String charsetName =
                        CharsetIdentification.getCharset(
                                metadata, content, maxLengthCharsetDetection);
                Charset charset =
                        (charsetName == null || charsetName.isBlank())
                                ? StandardCharsets.UTF_8
                                : Charset.forName(charsetName);

                Document doc = Jsoup.parse(new String(content, charset), url);
                doc.outputSettings().syntax(Document.OutputSettings.Syntax.xml);

                String xml =
                        "<?xml version=\"1.0\" encoding=\""
                                + charset.name()
                                + "\"?>\n"
                                + doc.html();
                output = xml.getBytes(charset);

                // Record that the payload is now XML, so the WARC response
                // headers and any downstream consumers see the right type.
                metadata.setValue("content-type", "application/xhtml+xml");

                LOG.debug(
                        "Converted {} HTML bytes to {} XML bytes for {}",
                        content.length,
                        output.length,
                        url);
            } catch (Exception e) {
                LOG.warn("Failed to convert HTML to XML for {}: {}", url, e.getMessage());
            }
        }

        collector.emit(tuple, new Values(url, output, metadata));
        collector.ack(tuple);
    }

    private boolean isHtml(Metadata metadata) {
        String ct = metadata.getFirstValue("content-type");
        if (ct == null) {
            return false;
        }
        return ct.toLowerCase().contains("html");
    }

    @Override
    public void declareOutputFields(OutputFieldsDeclarer declarer) {
        declarer.declare(new Fields("url", "content", "metadata"));
    }
}
