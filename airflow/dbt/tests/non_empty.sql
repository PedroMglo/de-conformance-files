select * from {{ ref('observation_totals') }} where observation_count < 3
