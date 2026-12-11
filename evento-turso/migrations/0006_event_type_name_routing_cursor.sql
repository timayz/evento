-- A subscription that follows events by name reads under a routing key most of
-- the time: the executor's default, or none (`routing_key IS NULL`). No index
-- carried the name and the key together, so such a read sought one and filtered
-- the other row by row: every event of the type past the cursor under no key,
-- or every event of the name under another key. A subscription following a
-- name seldom written, on a type written to all the time, paid for each event
-- since its cursor, on every pass and every `lag()` (#635). This index seeks
-- the name, the key, then the cursor. `idx_event_type_name_cursor` stays for
-- the reads under every key.
CREATE INDEX idx_event_type_name_routing_cursor ON event (aggregator_type, name, routing_key, timestamp, timestamp_subsec, version, id);
