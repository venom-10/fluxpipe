package io.fluxpipe;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.validation.constraints.*;
import java.util.*;

record Rules(boolean uppercase, @Min(0) long minCents,
             @NotEmpty @Size(max=20) Set<@NotNull @Pattern(regexp="[A-Z_]{1,32}") String> statuses) {

    record Row(long id, String customer, long amount_cents, String status, int removed) {}
    record Event(String event_id, Long order_id, String outcome, String reason, JsonNode payload, Row sink) {}

    Event map(ObjectMapper json, String raw, String coordinate) {
        JsonNode root;
        try {
            root = json.readTree(raw);
        } catch (Exception ex) {
            return malformed(json, raw, coordinate);
        }
        String op = root.path("op").asText("");
        boolean delete = op.equals("d");
        JsonNode row = root.path(delete ? "before" : "after");
        JsonNode key = row.path("id");
        JsonNode lsn = root.path("source").path("lsn");
        if (!Set.of("c","r","u","d").contains(op) || !key.isIntegralNumber()
                || !key.canConvertToLong() || (!op.equals("r") && !lsn.isIntegralNumber()))
            return malformed(json, raw, coordinate);

        long id = key.longValue();
        String event = op + ":" + id + ":" + (op.equals("r") ? "initial" : lsn.asText());
        Row removed = new Row(id, "", 0, "", 1);
        if (delete) return new Event(event, id, "deleted", null, null, removed);

        String name = row.path("customer").asText("").strip();
        String status = row.path("status").asText("");
        JsonNode amount = row.path("amount_cents");
        String error = null;
        if (!row.path("customer").isTextual() || name.isEmpty()) error = "customer";
        else if (!amount.isIntegralNumber() || !amount.canConvertToLong() || amount.longValue() < minCents)
            error = "amount";
        else if (!status.matches("[A-Z_]{1,32}")) error = "status";

        if (error != null) return new Event(event, id, "invalid", error, root, removed);
        if (!statuses.contains(status)) return new Event(event, id, "filtered", null, null, removed);
        return new Event(event, id, "accepted", null, null,
                new Row(id, uppercase ? name.toUpperCase(Locale.ROOT) : name, amount.longValue(), status, 0));
    }

    private Event malformed(ObjectMapper json, String raw, String coordinate) {
        return new Event("bad:" + coordinate, null, "invalid", "envelope", json.valueToTree(raw), null);
    }
}
