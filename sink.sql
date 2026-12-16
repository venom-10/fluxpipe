CREATE TABLE order_versions (
  id Int64, customer String, amount_cents Int64, status String,
  version UInt64, removed UInt8
) ENGINE=ReplacingMergeTree(version) ORDER BY id;
CREATE VIEW orders_current AS
SELECT id,customer,amount_cents,status,version FROM order_versions FINAL WHERE removed=0;
