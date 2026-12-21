create table if not exists product (
    id bigserial primary key,
    identifier varchar(100) not null unique,
    amount integer not null
);
create table if not exists processed_events (
    event_id varchar(100) primary key,
    processed_at timestamptz not null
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
