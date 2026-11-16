-- Observed once, before an edge may consume saved offsets. Unknown legacy
-- generations require an explicit operator pin; never guess from offset range.
ALTER TABLE stream_tables ADD COLUMN topic_id UUID;
ALTER TABLE stream_tables ADD CONSTRAINT stream_topic_id_nonzero
    CHECK (topic_id IS NULL OR topic_id <> '00000000-0000-0000-0000-000000000000'::uuid);
