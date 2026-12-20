package io.fluxpipe;

import jakarta.validation.Valid;
import java.util.*;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.web.bind.annotation.*;

@RestController
@ConditionalOnProperty(name="role", havingValue="api")
@RequestMapping("/pipelines/orders")
record PipelineApi(Store store) {
    @GetMapping
    Map<String,Object> state() {
        return Map.of("running",store.running(),"rules",store.rules(),"counts",store.db().queryForList(
            "select outcome, delivered, count(*) from deliveries group by outcome, delivered"));
    }

    @PutMapping("/rules")
    Rules update(@Valid @RequestBody Rules rules) {
        store.db().update("update pipeline set uppercase=?, min_cents=?, statuses=?",
            rules.uppercase(), rules.minCents(), String.join(",",rules.statuses()));
        return store.rules();
    }

    @PutMapping("/running")
    boolean run(@RequestBody boolean running) {
        store.db().update("update pipeline set running=?", running);
        return running;
    }

    @GetMapping("/quarantine")
    List<?> quarantine(@RequestParam(defaultValue="9223372036854775807") long before) {
        return store.db().queryForList("""
            select version,event_id,order_id,reason,payload::text,processed_at
            from deliveries where outcome='invalid' and version < ? order by version desc limit 50
            """, before);
    }
}
