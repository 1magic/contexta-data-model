MODEL (
  name silver.flex_order_renew_current,
  kind FULL,
  description '灵活短租续租单当前态：每个 (source_id, id) 取 modify_time 最新、且未删除的一行。',
  columns (
    id VARCHAR,
    order_renew_id VARCHAR,
    order_id VARCHAR,
    project_id VARCHAR,
    project_name VARCHAR,
    order_team_id VARCHAR,
    customer_id VARCHAR,
    type VARCHAR,
    remark VARCHAR,
    create_user_id VARCHAR,
    create_user_name VARCHAR,
    status VARCHAR,
    is_finish INTEGER,
    create_time TIMESTAMP,
    modify_time TIMESTAMP,
    is_delete INTEGER,
    source_id VARCHAR,
    ingest_batch_id VARCHAR,
    ingested_at TIMESTAMP WITH TIME ZONE
  ),
  audits (
    not_null(columns := (id, source_id, modify_time, ingested_at)),
    unique_combination_of_columns(columns := (source_id, id)),
    number_of_rows(threshold := 0)
  )
);

SELECT
  t.id,
  t.order_renew_id,
  t.order_id,
  t.project_id,
  t.project_name,
  t.order_team_id,
  t.customer_id,
  t.type,
  t.remark,
  t.create_user_id,
  t.create_user_name,
  t.status,
  t.is_finish,
  t.create_time,
  t.modify_time,
  t.is_delete,
  t.source_id,
  t.ingest_batch_id,
  t.ingested_at
FROM iceberg.raw.cm_flex_order_renew AS t
INNER JOIN (
  SELECT source_id, id, MAX(modify_time) AS max_modify_time
  FROM iceberg.raw.cm_flex_order_renew
  GROUP BY source_id, id
) AS m
  ON t.source_id = m.source_id
 AND t.id = m.id
 AND t.modify_time = m.max_modify_time
WHERE COALESCE(t.is_delete, 0) = 0
