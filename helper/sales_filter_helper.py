"""
Shared SAP HANA SQL filter helper for common Replacement & Export sales rules:
  - indicator_cancel <> 'X'
  - distribution_channel IN ('10', '50')
  - Division / SPART IN ('10', '20')
  - Country filter via LAND1 (10 -> IN/NP/BT, 50 -> NP/BT)
  - Customer Master active filter (KLABC <> 'X')
  - Reporting year bounds via ZITR_DayAttribute_01_TR (REP_MONTH)
"""

from helper.period_filter_helper import get_rep_month_bounds


def get_rep_year_bounds(hana_cursor, schema, year):
    """Returns (start_date_str, end_date_str) for an entire reporting year (YYYY01..YYYY12)."""
    if not year or not str(year).strip().isdigit():
        return None, None
    yr_int = int(str(year).strip())
    rep_s, _ = get_rep_month_bounds(hana_cursor, schema, f"{yr_int}01")
    _, rep_e = get_rep_month_bounds(hana_cursor, schema, f"{yr_int}12")
    return rep_s, rep_e


def get_common_sales_where_clause(alias="s", include_land1=True):
    """
    Returns standard SAP HANA Replacement/Export sales filter conditions:
      - Non-cancelled invoices (indicator_cancel <> 'X')
      - Distribution channel 10 & 50
      - Division / SPART 10 & 20
      - Country filter via LAND1 (10 -> IN/NP/BT, 50 -> NP/BT)
    """
    p = f"{alias}." if alias else ""
    base = (
        f'COALESCE({p}"indicator_cancel", \'\') <> \'X\' '
        f'AND ({p}"distribution_channel" IN (\'10\', \'50\') OR {p}"distribution_channel" IN (10, 50)) '
        f'AND {p}"SPART" IN (\'10\', \'20\')'
    )
    if include_land1:
        base += (
            f' AND ('
            f'({p}"distribution_channel" IN (\'10\', 10) AND COALESCE(NULLIF({p}"LAND1", \'\'), \'IN\') IN (\'IN\', \'NP\', \'BT\')) '
            f'OR ({p}"distribution_channel" IN (\'50\', 50) AND {p}"LAND1" IN (\'NP\', \'BT\'))'
            f')'
        )
    return base


def get_common_customer_filter(cust_alias="cm"):
    """Returns standard Customer Master active filter (KLABC <> 'X')."""
    p = f"{cust_alias}." if cust_alias else ""
    return f'COALESCE({p}"KLABC", \'\') <> \'X\''
