-- Every source event should retain its monetary amounts in the connector output.
select
    cast(pde_id as {{ dbt.type_string() }}) as claim_id,
    cast(cvrd_d_plan_pd_amt as {{ dbt.type_numeric() }}) as paid_amount,
    cast(tot_rx_cst_amt as {{ dbt.type_numeric() }}) as allowed_amount,
    cast(plro_amt as {{ dbt.type_numeric() }}) as copayment_amount
from {{ ref('pde') }}

{{ dbt.except() }}

-- Compare at the same scale so set-operation coercion cannot mask rounding.
select
    claim_id,
    cast(paid_amount as {{ dbt.type_numeric() }}) as paid_amount,
    cast(allowed_amount as {{ dbt.type_numeric() }}) as allowed_amount,
    cast(copayment_amount as {{ dbt.type_numeric() }}) as copayment_amount
from {{ ref('pharmacy_claim') }}
