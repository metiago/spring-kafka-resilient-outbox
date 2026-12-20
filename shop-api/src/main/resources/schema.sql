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
