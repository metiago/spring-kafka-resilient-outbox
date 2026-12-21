create table if not exists processed_events (
    event_id varchar(64) primary key,
    processed_at timestamptz not null default now()
);

create table if not exists accounts (
    account_id varchar(64) primary key,
    currency varchar(3) not null default 'BRL',
    balance numeric(19, 4) not null default 0,
    created_at timestamptz not null default now(),
    constraint balance_non_negative check (balance >= 0)
);

create table if not exists ledger_transactions (
    transaction_id uuid primary key,
    event_id varchar(64) not null unique,
    reference_id varchar(64) not null,
    description varchar(255),
    created_at timestamptz not null default now()
);

create table if not exists ledger_entries (
    entry_id uuid primary key,
    transaction_id uuid not null references ledger_transactions(transaction_id),
    account_id varchar(64) not null references accounts(account_id),
    direction varchar(6) not null check (direction in ('DEBIT', 'CREDIT')),
    amount numeric(19, 4) not null check (amount > 0),
    created_at timestamptz not null default now()
);
