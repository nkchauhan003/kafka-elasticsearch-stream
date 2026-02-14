package com.cb.stream;

import co.elastic.clients.elasticsearch.ElasticsearchClient;
import com.cb.avro.UserEvent;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.xml.XmlMapper;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.KStream;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

import java.util.HashMap;
import java.util.Map;

@Component
public class UserEventStream {

    private final ElasticsearchClient client;
    private final ObjectMapper jsonMapper = new ObjectMapper();
    private final XmlMapper xmlMapper = new XmlMapper();

    public UserEventStream(ElasticsearchClient client) {
        this.client = client;
    }

    @Autowired
    public void process(StreamsBuilder builder) {

        KStream<String, UserEvent> stream =
                builder.stream("user-events");

        stream.foreach((key, record) -> {
            try {

                Map<String, Object> document = new HashMap<>();

                record.getSchema().getFields().forEach(field ->
                        document.put(field.name(),
                                record.get(field.pos()))
                );

                String json = jsonMapper.writeValueAsString(document);
                String xml = xmlMapper.writeValueAsString(document);

                client.index(i -> i
                        .index("user-events-index")
                        .id(document.get("id").toString())
                        .document(Map.of("json", json, "xml", xml)));

            } catch (Exception e) {
                e.printStackTrace();
            }
        });

    }
}
