create table if not exists product (
    id bigserial primary key,
    identifier varchar(100) not null unique,
    amount integer not null
);
create table if not exists processed_events (
    event_id varchar(100) primary key,
    processed_at timestamptz not null
);
