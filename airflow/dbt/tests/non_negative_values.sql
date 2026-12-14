select * from {{ ref('int_observations') }} where doubled_value < 0
