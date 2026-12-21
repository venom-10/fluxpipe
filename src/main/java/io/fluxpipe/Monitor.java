package io.fluxpipe;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.micrometer.core.instrument.MeterRegistry;
import jakarta.annotation.PreDestroy;
import org.apache.kafka.clients.admin.*;
import org.apache.kafka.common.TopicPartition;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.net.URI;
import java.net.http.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.atomic.AtomicLong;

@Component
@ConditionalOnProperty(name="role", havingValue="api")
class Monitor {
    private final Admin admin;
    private final HttpClient client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(2)).build();
    private final AtomicLong lag, connector, sink;
    private final String group;

    Monitor(MeterRegistry metrics, KafkaProperties kafka) {
        var config = kafka.buildAdminProperties(null);
        config.put("default.api.timeout.ms",5000);
        config.put("request.timeout.ms",4000);
        admin = Admin.create(config);
        group = kafka.getConsumer().getGroupId();
        lag = metrics.gauge("fluxpipe.lag", new AtomicLong(-1));
        connector = metrics.gauge("fluxpipe.connector", new AtomicLong());
        sink = metrics.gauge("fluxpipe.sink", new AtomicLong());
    }

    @PreDestroy
    void close() { admin.close(Duration.ofSeconds(2)); }

    @Scheduled(fixedDelay=5000)
    void inspect() {
        try {
            String topic = "shop.public.orders";
            var partitions = admin.describeTopics(List.of(topic)).allTopicNames().get().get(topic).partitions();
            Map<TopicPartition,OffsetSpec> latest = new HashMap<>();
            for (var p : partitions) latest.put(new TopicPartition(topic,p.partition()),OffsetSpec.latest());
            var offsets = admin.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata().get();
            long total = 0;
            for (var end : admin.listOffsets(latest).all().get().entrySet()) {
                var offset = offsets.get(end.getKey());
                total += Math.max(0,end.getValue().offset()-(offset==null ? 0 : offset.offset()));
            }
            lag.set(total);
        } catch (Exception e) { lag.set(-1); }
        try {
            var status = new ObjectMapper().readTree(get("http://connect:8083/connectors/orders/status"));
            connector.set(status.at("/connector/state").asText().equals("RUNNING")
                    && status.at("/tasks/0/state").asText().equals("RUNNING") ? 1 : 0);
        } catch (Exception e) { connector.set(0); }
        try { sink.set(get("http://clickhouse:8123/ping").strip().equals("Ok.") ? 1 : 0); }
        catch (Exception e) { sink.set(0); }
    }

    private String get(String url) throws Exception {
        var request = HttpRequest.newBuilder(URI.create(url)).timeout(Duration.ofSeconds(3)).build();
        return client.send(request,HttpResponse.BodyHandlers.ofString()).body();
    }
}
