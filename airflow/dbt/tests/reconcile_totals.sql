select * from {{ ref('observation_totals') }} where doubled_total != (select sum(value)*2 from {{ ref('stg_observations') }})
