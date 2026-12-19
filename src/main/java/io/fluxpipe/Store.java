package io.fluxpipe;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;
import java.util.*;

@Component
record Store(JdbcTemplate db) {
    Rules rules() {
        return db.queryForObject("select * from pipeline", (rs, n) ->
            new Rules(rs.getBoolean("uppercase"), rs.getLong("min_cents"),
                Set.copyOf(Arrays.asList(rs.getString("statuses").split(",")))));
    }

    boolean running() {
        return Boolean.TRUE.equals(db.queryForObject("select running from pipeline", Boolean.class));
    }
}
