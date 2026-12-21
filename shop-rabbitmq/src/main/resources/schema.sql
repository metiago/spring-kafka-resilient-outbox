create table if not exists shop_orders (
    id bigserial primary key,
    identifier varchar(100) not null unique,
    buyer_identifier varchar(100) not null,
    status varchar(30) not null,
    created_at timestamptz not null default now()
);
create table if not exists outbox_events (
    id bigserial primary key,
    event_id varchar(100) not null unique,
    exchange_name varchar(128) not null,
    routing_key varchar(128) not null,
    payload text not null,
    created_at timestamptz not null default now(),
    published boolean not null default false
);
create index if not exists idx_rabbit_outbox_unpublished on outbox_events (id) where published = false;
create table if not exists processed_events (
    event_id varchar(100) primary key,
    processed_at timestamptz not null default now()
);
