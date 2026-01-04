{{ config(materialized='table') }}

WITH prompt_stats AS (
    SELECT
        prompt_text,
        COUNT(*) AS times_asked,
        ROUND(AVG(tokens_used), 0) AS avg_tokens,
        ROUND(AVG(response_length), 0) AS avg_response_length,
        ROUND(AVG(token_efficiency), 2) AS avg_token_efficiency,
        MIN(response_timestamp) AS first_asked,
        MAX(response_timestamp) AS last_asked
    FROM {{ ref('stg_grok_responses') }}
    GROUP BY 1
)

SELECT 
    *,
    ROUND(EXTRACT(EPOCH FROM (last_asked - first_asked)) / 3600, 1) AS hours_between_first_last
FROM prompt_stats
ORDER BY times_asked DESC, avg_tokens DESC