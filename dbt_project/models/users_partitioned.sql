{{ config(
    materialized='table',
    properties={
      "format": "'PARQUET'",
      "partitioning": "ARRAY['day(created_at)']"
    }
) }}

WITH raw_users AS (
    SELECT
        payload.after.id as id,
        payload.after.name as name,
        payload.after.email as email,
        CAST(to_unixtime(from_iso8601_timestamp(payload.after.created_at)) AS TIMESTAMP) as created_at,
        CAST(to_unixtime(from_iso8601_timestamp(payload.after.updated_at)) AS TIMESTAMP) as updated_at
    FROM {{ source('iceberg', 'raw_users') }}
    WHERE payload.op != 'd' -- Filter out deletes for simplistic append/upsert logic
)

SELECT * FROM raw_users
