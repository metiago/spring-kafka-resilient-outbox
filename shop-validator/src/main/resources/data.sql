insert into product (identifier, amount) values
 ('123456789', 100), ('987654321', 200)
on conflict (identifier) do nothing;
-- Earlier seeds inserted explicit ids without advancing the identity sequence; realign it so later inserts don't collide.
select setval(pg_get_serial_sequence('product', 'id'), (select coalesce(max(id), 0) + 1 from product), false);
