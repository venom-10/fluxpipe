CREATE TABLE orders (
  id bigint PRIMARY KEY,
  customer text,
  amount_cents bigint,
  status text
);
INSERT INTO orders VALUES (1,'Sam',1999,'PAID'),(2,'Jo',300,'PENDING'),(3,'',800,'PAID');
CREATE TABLE pipeline (
  id text PRIMARY KEY CHECK (id='orders'),
  running boolean NOT NULL DEFAULT true,
  uppercase boolean NOT NULL DEFAULT false,
  min_cents bigint NOT NULL DEFAULT 1,
  statuses text NOT NULL DEFAULT 'PAID,SHIPPED'
);
INSERT INTO pipeline(id) VALUES ('orders');
CREATE TABLE deliveries (
  event_id text PRIMARY KEY,
  version bigserial UNIQUE,
  order_id bigint,
  outcome text NOT NULL,
  reason text,
  payload jsonb,
  sink jsonb,
  delivered boolean DEFAULT false,
  processed_at timestamptz DEFAULT now()
);
CREATE INDEX quarantine ON deliveries(version DESC) WHERE outcome='invalid';
