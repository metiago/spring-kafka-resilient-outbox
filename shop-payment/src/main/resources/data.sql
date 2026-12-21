insert into accounts (account_id, currency, balance) values
    ('buyer-123', 'BRL', 500.0000),
    ('buyer-broke', 'BRL', 10.0000),
    ('MERCHANT_ESCROW', 'BRL', 0.0000)
on conflict (account_id) do nothing;
