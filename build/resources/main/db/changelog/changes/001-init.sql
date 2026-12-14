--liquibase formatted sql

--changeset saga:001-inventory
CREATE TABLE inventory (
    product_id  VARCHAR(64) PRIMARY KEY,
    available   INT    NOT NULL CHECK (available >= 0),
    reserved    INT    NOT NULL DEFAULT 0 CHECK (reserved >= 0),
    version     BIGINT NOT NULL DEFAULT 0     -- optimistic locking (@Version)
);
--rollback DROP TABLE inventory;

--changeset saga:002-reservations
CREATE TABLE reservations (
    id          BIGSERIAL PRIMARY KEY,
    order_id    UUID        NOT NULL,
    product_id  VARCHAR(64) NOT NULL REFERENCES inventory(product_id),
    quantity    INT         NOT NULL CHECK (quantity > 0),
    status      VARCHAR(16) NOT NULL,         -- RESERVED / RELEASED
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (order_id, product_id)
);
--rollback DROP TABLE reservations;

--changeset saga:003-outbox
CREATE TABLE outbox (
    id             UUID PRIMARY KEY,
    aggregatetype  VARCHAR(255) NOT NULL,
    aggregateid    VARCHAR(255) NOT NULL,
    type           VARCHAR(255) NOT NULL,
    payload        JSONB        NOT NULL,
    created_at     TIMESTAMPTZ  NOT NULL DEFAULT now()
);
--rollback DROP TABLE outbox;

--changeset saga:004-processed-events
CREATE TABLE processed_events (
    event_id      UUID PRIMARY KEY,
    processed_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);
--rollback DROP TABLE processed_events;

--changeset saga:005-seed-inventory context:dev
INSERT INTO inventory (product_id, available) VALUES
    ('PROD-1', 100), ('PROD-2', 50), ('PROD-3', 10);
--rollback DELETE FROM inventory WHERE product_id IN ('PROD-1','PROD-2','PROD-3');
