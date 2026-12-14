--liquibase formatted sql

--changeset saga:006-outbox-published
ALTER TABLE outbox
    ADD COLUMN published    BOOLEAN     NOT NULL DEFAULT FALSE,
    ADD COLUMN published_at TIMESTAMPTZ;

CREATE INDEX idx_outbox_unpublished ON outbox (created_at) WHERE published = FALSE;
--rollback DROP INDEX idx_outbox_unpublished; ALTER TABLE outbox DROP COLUMN published_at, DROP COLUMN published;
