select count(*) as observation_count, sum(doubled_value) as doubled_total from {{ ref('int_observations') }}
