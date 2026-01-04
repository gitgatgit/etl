{{ config(materialized='view') }}

SELECT
    response_hour,
    model,
    COUNT(*) AS total_requests,
    SUM(tokens_used) AS total_tokens,
    ROUND(AVG(tokens_used), 0) AS avg_tokens_per_request,
    SUM(prompt_tokens) AS total_prompt_tokens,
    SUM(completion_tokens) AS total_completion_tokens,
    ROUND(AVG(response_length), 0) AS avg_response_length,
    ROUND(AVG(prompt_length), 0) AS avg_prompt_length,
    ROUND(AVG(token_efficiency), 2) AS avg_token_efficiency,
    SUM(CASE WHEN has_search THEN 1 ELSE 0 END) AS requests_with_search,
    MIN(response_timestamp) AS first_request,
    MAX(response_timestamp) AS last_request
FROM {{ ref('stg_grok_responses') }}
GROUP BY 1, 2