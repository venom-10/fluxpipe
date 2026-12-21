package io.fluxpipe;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import java.util.Set;
import static org.junit.jupiter.api.Assertions.*;

class RulesTest {
    final ObjectMapper json = new ObjectMapper();
    final Rules rules = new Rules(true,100,Set.of("PAID"));
    final String valid = """
        {"op":"c","source":{"lsn":123},"after":{"id":1,"customer":"  Sam ","amount_cents":100,"status":"PAID"}}
        """;

    Rules.Event map(String input) { return rules.map(json,input,"0:1"); }

    @Test void normalizeAtThreshold() {
        assertEquals(new Rules.Row(1,"SAM",100,"PAID",0),map(valid).sink());
    }

    @Test void filterRemovesPreviousValue() {
        var event = map(valid.replace("PAID","PENDING"));
        assertEquals("filtered",event.outcome());
        assertEquals(1,event.sink().removed());
    }

    @Test void quarantinePreservesEvidence() {
        var event = map(valid.replace("100","99"));
        assertEquals("amount",event.reason());
        assertEquals(99,event.payload().at("/after/amount_cents").asInt());
        assertEquals(1,event.sink().removed());
    }

    @Test void deleteWithOnlyKey() {
        assertEquals("deleted",map("{\"op\":\"d\",\"before\":{\"id\":1},\"source\":{\"lsn\":2}}").outcome());
    }

    @ParameterizedTest @ValueSource(strings={"","null","{","{}","[]"})
    void malformedIsQuarantined(String raw) { assertEquals("bad:0:1",map(raw).event_id()); }

    @Test void replayIdentity() {
        assertEquals(map(valid).event_id(),rules.map(json,valid,"1:42").event_id());
        assertNotEquals(map(valid).event_id(),map(valid.replace("123","124")).event_id());
    }
}
