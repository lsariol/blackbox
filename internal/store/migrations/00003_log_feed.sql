-- The log feed: every record in the order it was committed, for services that
-- read all of Blackbox's lines once. Triggers keep the order, so every writer
-- follows it, an older Blackbox that doesn't know about the feed included:
--
-- - Before an insert hands out any id, it takes one transaction lock, held to
--   commit, so ids are committed in the order they were handed out.
-- - After it, an id at or below the committed highwater is refused, and the
--   highwater moves to the batch's highest id.
-- - A delete moves the evicted highwater to the highest id it removed, so a
--   reader knows when lines after its position went before it read them.
--
-- The feed is only as reliable as these triggers: disabling them, or loading
-- rows with session_replication_role = replica, needs blackbox.rotate_feed_epoch()
-- afterwards. So does restoring the database from a backup. A restored dump is
-- also caught on its own: the state row names the database it was written in,
-- readers are refused while it names another, and the next insert starts a new
-- epoch.

-- +goose Up

-- The feed ties itself to its database with pg_control_system(), which every role may run unless
-- an administrator revoked it. Check first, so a missing grant stops this migration before it changes anything.
-- +goose StatementBegin
DO $$
DECLARE
    r text;
BEGIN
    -- current_user is the role this migration runs as: blackbox_owner, which blackbox_migrator becomes.
    FOREACH r IN ARRAY ARRAY[current_user::text, 'blackbox_app', 'blackbox_reader'] LOOP
        IF NOT has_function_privilege(r, 'pg_catalog.pg_control_system()', 'EXECUTE') THEN
            RAISE EXCEPTION 'blackbox feed: % can''t run pg_control_system(), which ties the feed to its database: as Admin, run GRANT EXECUTE ON FUNCTION pg_catalog.pg_control_system() TO blackbox_owner, blackbox_app, blackbox_reader; in this database, then start Blackbox again', r;
        END IF;
    END LOOP;
END $$;
-- +goose StatementEnd

-- Wait for writers in flight, and keep new ones out until the triggers exist.
LOCK TABLE blackbox.records IN ACCESS EXCLUSIVE MODE;

-- One id at a time from the sequence: a session's cache would hand ids out of order.
ALTER TABLE blackbox.records ALTER COLUMN id SET CACHE 1;

-- Lines saved without their fields because Postgres refused them.
ALTER TABLE blackbox.records ADD COLUMN attrs_dropped boolean NOT NULL DEFAULT false;

-- The database the feed's state belongs to: a restored dump is a new server or a new database.
-- Both values survive restarts, so a restart never looks like a restore.
-- +goose StatementBegin
CREATE FUNCTION blackbox.feed_identity() RETURNS text LANGUAGE sql STABLE AS $$
    SELECT (SELECT system_identifier FROM pg_control_system())::text || '/' ||
           (SELECT oid FROM pg_database WHERE datname = current_database())::text
$$;
-- +goose StatementEnd

-- One row. epoch names the id space: it changes when positions stop meaning what they did.
CREATE TABLE blackbox.feed_state (
    id                    boolean PRIMARY KEY DEFAULT true CHECK (id),
    epoch                 uuid NOT NULL,
    epoch_started_at      timestamptz NOT NULL,
    database_identity     text NOT NULL,
    committed_highwater   bigint NOT NULL,
    evicted_highwater     bigint NOT NULL,
    attrs_dropped_records bigint NOT NULL DEFAULT 0,
    attrs_dropped_at      timestamptz,
    records_refused       bigint NOT NULL DEFAULT 0, -- lines not stored at all, each a record_refused gap
    records_refused_at    timestamptz
);

-- Lines from before the feed are delivered but not certified: some may already be gone.
INSERT INTO blackbox.feed_state (epoch, epoch_started_at, database_identity, committed_highwater, evicted_highwater)
SELECT gen_random_uuid(), now(), blackbox.feed_identity(), hw, hw
  FROM (SELECT GREATEST(
            COALESCE(pg_sequence_last_value(pg_get_serial_sequence('blackbox.records', 'id')::regclass), 0),
            COALESCE((SELECT MAX(id) FROM blackbox.records), 0)) AS hw) h;

-- +goose StatementBegin
CREATE FUNCTION blackbox.feed_lock() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    -- 7219801262017310 is the feed's lock, used only here and in rotate_feed_epoch.
    PERFORM pg_advisory_xact_lock(7219801262017310);
    RETURN NULL;
END $$;
-- +goose StatementEnd

-- +goose StatementBegin
CREATE FUNCTION blackbox.feed_commit() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    lowest    bigint;
    highest   bigint;
    dropped   bigint;
    committed bigint;
    here      text := blackbox.feed_identity();
    written   text;
BEGIN
    SELECT MIN(id), MAX(id), COUNT(*) FILTER (WHERE attrs_dropped) INTO lowest, highest, dropped FROM new_rows;
    IF highest IS NULL THEN
        RETURN NULL;
    END IF;
    UPDATE blackbox.feed_state
       SET committed_highwater = highest,
           attrs_dropped_records = attrs_dropped_records + dropped,
           attrs_dropped_at = CASE WHEN dropped > 0 THEN now() ELSE attrs_dropped_at END
     WHERE committed_highwater < lowest AND database_identity = here;
    IF FOUND THEN
        RETURN NULL;
    END IF;
    SELECT committed_highwater, database_identity INTO committed, written FROM blackbox.feed_state;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'blackbox feed: feed_state has no row, so records can''t be saved in order: run the migrations again';
    END IF;
    IF written <> here THEN
        -- A restored dump: positions handed out before can't be trusted, and lines after the dump are lost.
        UPDATE blackbox.feed_state
           SET epoch = gen_random_uuid(), epoch_started_at = now(), database_identity = here,
               committed_highwater = highest, evicted_highwater = lowest - 1,
               attrs_dropped_records = dropped, attrs_dropped_at = CASE WHEN dropped > 0 THEN now() END,
               records_refused = 0, records_refused_at = NULL;
        RETURN NULL;
    END IF;
    RAISE EXCEPTION 'blackbox feed: record id % is at or below the committed highwater %: run blackbox.rotate_feed_epoch() if the database was restored or its sequence reset', lowest, committed;
END $$;
-- +goose StatementEnd

-- +goose StatementBegin
CREATE FUNCTION blackbox.feed_evict() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    highest bigint;
BEGIN
    SELECT MAX(id) INTO highest FROM old_rows;
    IF highest IS NOT NULL THEN
        UPDATE blackbox.feed_state SET evicted_highwater = GREATEST(evicted_highwater, highest);
    END IF;
    RETURN NULL;
END $$;
-- +goose StatementEnd

-- +goose StatementBegin
CREATE FUNCTION blackbox.feed_truncate() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    UPDATE blackbox.feed_state SET evicted_highwater = GREATEST(evicted_highwater, committed_highwater);
    RETURN NULL;
END $$;
-- +goose StatementEnd

-- +goose StatementBegin
CREATE FUNCTION blackbox.feed_keep_id() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'blackbox feed: a record''s id never changes';
END $$;
-- +goose StatementEnd

CREATE TRIGGER feed_lock BEFORE INSERT ON blackbox.records
    FOR EACH STATEMENT EXECUTE FUNCTION blackbox.feed_lock();
CREATE TRIGGER feed_commit AFTER INSERT ON blackbox.records
    REFERENCING NEW TABLE AS new_rows FOR EACH STATEMENT EXECUTE FUNCTION blackbox.feed_commit();
CREATE TRIGGER feed_evict AFTER DELETE ON blackbox.records
    REFERENCING OLD TABLE AS old_rows FOR EACH STATEMENT EXECUTE FUNCTION blackbox.feed_evict();
CREATE TRIGGER feed_truncate AFTER TRUNCATE ON blackbox.records
    FOR EACH STATEMENT EXECUTE FUNCTION blackbox.feed_truncate();
CREATE TRIGGER feed_keep_id BEFORE UPDATE ON blackbox.records
    FOR EACH ROW WHEN (OLD.id IS DISTINCT FROM NEW.id) EXECUTE FUNCTION blackbox.feed_keep_id();

-- A new epoch, after a restore or anything else that broke the order; run as blackbox_migrator.
-- Every reader's position is refused (409) and it starts again; nothing before now is certified.
-- +goose StatementBegin
CREATE FUNCTION blackbox.rotate_feed_epoch() RETURNS uuid LANGUAGE plpgsql AS $$
DECLARE
    fresh uuid := gen_random_uuid();
    hw    bigint;
BEGIN
    PERFORM pg_advisory_xact_lock(7219801262017310);
    hw := GREATEST(
        COALESCE(pg_sequence_last_value(pg_get_serial_sequence('blackbox.records', 'id')::regclass), 0),
        COALESCE((SELECT MAX(id) FROM blackbox.records), 0));
    UPDATE blackbox.feed_state
       SET epoch = fresh, epoch_started_at = now(), database_identity = blackbox.feed_identity(),
           committed_highwater = hw, evicted_highwater = hw, attrs_dropped_records = 0, attrs_dropped_at = NULL,
           records_refused = 0, records_refused_at = NULL;
    IF NOT FOUND THEN
        INSERT INTO blackbox.feed_state (epoch, epoch_started_at, database_identity, committed_highwater, evicted_highwater)
        VALUES (fresh, now(), blackbox.feed_identity(), hw, hw);
    END IF;
    RETURN fresh;
END $$;
-- +goose StatementEnd
REVOKE EXECUTE ON FUNCTION blackbox.rotate_feed_epoch() FROM PUBLIC;

-- The collector's triggers read and move the feed's state; the API reads it.
GRANT SELECT, UPDATE ON blackbox.feed_state TO blackbox_app;
GRANT SELECT ON blackbox.feed_state TO blackbox_reader;
