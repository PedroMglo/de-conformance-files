select id, sequence, value from {{ ref('observations') }}
