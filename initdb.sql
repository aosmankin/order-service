SET TIME ZONE '+00:00';

DROP TABLE IF EXISTS items CASCADE;
DROP TABLE IF EXISTS payments CASCADE;
DROP TABLE IF EXISTS deliveries CASCADE;
DROP TABLE IF EXISTS orders CASCADE;

CREATE TABLE orders (
	order_uid          text PRIMARY KEY,
	track_number       text NOT NULL,
	entry              text NOT NULL,
	locale             text,
	internal_signature text,
	customer_id        text,
	delivery_service   text,
	shardkey           text,
	sm_id              integer,
	date_created       timestamptz,
	oof_shard          text
);

CREATE TABLE deliveries (
	order_uid text PRIMARY KEY REFERENCES orders(order_uid) ON DELETE CASCADE,
	name      text,
	phone     text,
	zip       text,
	city      text,
	address   text,
	region    text,
	email     text
);

CREATE TABLE payments (
	order_uid     text PRIMARY KEY REFERENCES orders(order_uid) ON DELETE CASCADE,
	transaction   text,
	request_id    text,
	currency      text,
	provider      text,
	amount        integer,
	payment_dt    bigint,
	bank          text,
	delivery_cost integer,
	goods_total   integer,
	custom_fee    integer
);

CREATE TABLE items (
	order_uid    text REFERENCES orders(order_uid) ON DELETE CASCADE,
	chrt_id      integer,
	track_number text,
	price        integer,
	rid          text,
	name         text,
	sale         integer,
	size         text,
	total_price  integer,
	nm_id        integer,
	brand        text,
	status       integer,
	PRIMARY KEY (order_uid, chrt_id)
);