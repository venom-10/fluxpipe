package io.fluxpipe;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.micrometer.core.instrument.*;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.util.backoff.FixedBackOff;

import java.net.URI;
import java.net.http.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

@Component
@ConditionalOnProperty(name="role", havingValue="worker")
class Worker {
    private final Store store;
    private final ObjectMapper json;
    private final MeterRegistry metrics;
    private final KafkaListenerEndpointRegistry listeners;
    private final HttpClient client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(3)).build();
    private final AtomicInteger active;
    private final URI sinkUrl;
    private final String password;
    private final String user;

    Worker(Store store, ObjectMapper json, MeterRegistry metrics, KafkaListenerEndpointRegistry listeners,
           @Value("${fluxpipe.clickhouse.url:http://clickhouse:8123}") String url,
           @Value("${fluxpipe.clickhouse.user:default}") String user,
           @Value("${fluxpipe.clickhouse.password:local}") String password) {
        this.sinkUrl = URI.create(url + "/?wait_end_of_query=1&query=INSERT%20INTO%20order_versions%20FORMAT%20JSONEachRow");
        this.password = password;
        this.user = user;
        this.store = store;
        this.json = json;
        this.metrics = metrics;
        this.listeners = listeners;
        active = metrics.gauge("fluxpipe.running", new AtomicInteger());
        for (String result : List.of("accepted","invalid","filtered","deleted","duplicate"))
            metrics.counter("fluxpipe.events","outcome",result);
        metrics.counter("fluxpipe.failures");
        metrics.timer("fluxpipe.delivery");
    }

    @Bean
    static DefaultErrorHandler retry() {
        return new DefaultErrorHandler(new FixedBackOff(2000, FixedBackOff.UNLIMITED_ATTEMPTS));
    }

    @Scheduled(fixedDelay=1000)
    void reconcile() {
        var listener = listeners.getListenerContainer("orders");
        if (listener == null) return;
        if (store.running()) {
            if (!listener.isRunning()) listener.start();
            listener.resume();
        }
        else listener.pause();
        active.set(listener.isRunning() && !listener.isPauseRequested() ? 1 : 0);
    }

    @KafkaListener(id="orders", idIsGroup=false, topics="shop.public.orders", autoStartup="false")
    void consume(List<ConsumerRecord<String,String>> batch) {
        try {
            deliver(batch);
        } catch (Exception error) {
            metrics.counter("fluxpipe.failures").increment();
            org.slf4j.LoggerFactory.getLogger(Worker.class).warn("Delivery retry for {} records: {}", batch.size(), error.toString());
            throw new IllegalStateException("Retrying uncommitted batch", error);
        }
    }

    private void deliver(List<ConsumerRecord<String,String>> batch) throws Exception {
        Rules rules = store.rules();
        Map<String,Long> timestamps = new LinkedHashMap<>();
        var events = new ArrayList<Rules.Event>();
        for (var record : batch) {
            var event = rules.map(json,record.value(),record.partition()+":"+record.offset());
            if (timestamps.putIfAbsent(event.event_id(),record.timestamp()) == null) events.add(event);
        }

        // Persist the first rule decision and version before any external side effect.
        store.db().update("""
            insert into deliveries(event_id,order_id,outcome,reason,payload,sink)
            select event_id,order_id,outcome,reason,payload,sink from jsonb_to_recordset(?::jsonb)
            as e(event_id text, order_id bigint, outcome text, reason text, payload jsonb, sink jsonb)
            on conflict(event_id) do nothing
            """, json.writeValueAsString(events));
        String keys = json.writeValueAsString(timestamps.keySet());
        List<String> rows = store.db().queryForList("""
            select (sink || jsonb_build_object('version',version))::text from deliveries
            where not delivered and sink is not null and event_id in
            (select jsonb_array_elements_text(?::jsonb)) order by version
            """, String.class, keys);
        if (!rows.isEmpty()) insert(String.join("\n", rows));

        var completed = store.db().queryForList("""
            update deliveries set delivered=true, sink=null, processed_at=clock_timestamp()
            where not delivered and event_id in (select jsonb_array_elements_text(?::jsonb))
            returning event_id,outcome
            """,keys);
        long now = System.currentTimeMillis();
        for (var result : completed) {
            metrics.counter("fluxpipe.events","outcome",result.get("outcome").toString()).increment();
            metrics.timer("fluxpipe.delivery").record(now-timestamps.get(result.get("event_id")), TimeUnit.MILLISECONDS);
        }
        metrics.counter("fluxpipe.events","outcome","duplicate").increment(batch.size()-completed.size());
    }

    private void insert(String body) throws Exception {
        var request = HttpRequest.newBuilder(sinkUrl)
            .timeout(Duration.ofSeconds(12)).header("X-ClickHouse-User", user)
            .header("X-ClickHouse-Key", password)
            .POST(HttpRequest.BodyPublishers.ofString(body)).build();
        var response = client.send(request,HttpResponse.BodyHandlers.ofString());
        if (response.statusCode()!=200 || !response.body().isBlank())
            throw new IllegalStateException("ClickHouse insert failed: HTTP " + response.statusCode());
    }
}
