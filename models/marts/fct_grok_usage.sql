{{ config(
    materialized='incremental',
    unique_key='id'
) }}

SELECT
    id,
    response_timestamp,
    response_date,
    response_hour,
    prompt_text,
    response_text,
    response_length,
    prompt_length,
    model,
    tokens_used,
    prompt_tokens,
    completion_tokens,
    token_efficiency,
    has_search
FROM {{ ref('stg_grok_responses') }}

{% if is_incremental() %}
WHERE response_timestamp > (SELECT MAX(response_timestamp) FROM {{ this }})
{% endif %}