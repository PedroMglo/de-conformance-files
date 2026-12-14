select id, sequence, value * 2 as doubled_value from {{ ref('stg_observations') }}
