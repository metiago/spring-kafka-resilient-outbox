create table if not exists shop (
    id bigserial primary key,
    buyer_identifier varchar(100) not null,
    identifier varchar(100) not null unique,
    status varchar(30) not null,
    date_shop date
);
create table if not exists shop_item (
    id bigserial primary key,
    product_identifier varchar(100) not null,
    amount integer not null,
    price real not null,
    shop_id bigint references shop(id)
);
create table if not exists outbox_events (
    id bigserial primary key,
    event_id varchar(100) not null unique,
    topic varchar(200) not null,
    message_key varchar(200) not null,
    payload text not null,
    created_at timestamptz not null,
    published boolean not null default false
);
create index if not exists idx_outbox_events_unpublished on outbox_events (id) where published = false;
create table if not exists idempotency_keys (
    idempotency_key varchar(128) primary key,
    request_hash varchar(64) not null,
    status varchar(20) not null,
    response_status int,
    response_body text,
    created_at timestamptz not null default now(),
    expires_at timestamptz not null
);
create table if not exists dead_letter_events (
    id uuid primary key,
    original_topic varchar(128) not null,
    dlt_topic varchar(128) not null,
    message_key varchar(128),
    payload text not null,
    exception_message text,
    status varchar(20) not null,
    created_at timestamptz not null default now(),
    resolved_at timestamptz
);
create index if not exists idx_dead_letter_events_status on dead_letter_events (status, created_at);
