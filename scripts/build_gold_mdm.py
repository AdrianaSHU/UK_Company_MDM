from pathlib import Path
import duckdb

PROJECT_ROOT = Path(__file__).resolve().parents[1]
BRONZE_PATH = PROJECT_ROOT / "data" / "bronze" / "companies.parquet"
FALLBACK_PATH = PROJECT_ROOT / "data" / "gold" / "companies.parquet"
SOURCE_PARQUET = BRONZE_PATH if BRONZE_PATH.is_file() else FALLBACK_PATH

GOLD_DIR = PROJECT_ROOT / "data" / "gold"
GOLD_DIR.mkdir(parents=True, exist_ok=True)

SNAPSHOT_DATE = "2026-12-15"

if not SOURCE_PARQUET.is_file():
    raise FileNotFoundError(f"Parquet file not found at {BRONZE_PATH} or {FALLBACK_PATH}")

con = duckdb.connect()
print(f"Reading 100% of records from: {SOURCE_PARQUET}")

# ---------------------------------------------------------
# 1. Silver / Scored View (All 5.7M+ Companies)
# ---------------------------------------------------------
con.execute(f"""
CREATE OR REPLACE TEMP VIEW scored_companies AS
WITH base AS (
    SELECT
        TRIM("CompanyNumber") AS company_number,
        "CompanyName"         AS company_name_raw,
        TRIM(regexp_replace(
            regexp_replace(
                regexp_replace(UPPER(COALESCE("CompanyName", '')), '[^A-Z0-9 ]', ' ', 'g'),
                '\\b(LIMITED|LTD|PLC|LLP|LP|INC|CIC|C I C)\\b', '', 'g'
            ),
            '\\s+', ' ', 'g'
        )) AS base_name_norm,

        -- Standardize mixed-case statuses
        CASE
            WHEN "CompanyStatus" IS NULL OR TRIM("CompanyStatus") = '' THEN 'Unknown'
            WHEN UPPER(TRIM("CompanyStatus")) = 'RECEIVERSHIP' THEN 'Receivership'
            WHEN UPPER(TRIM("CompanyStatus")) = 'ADMINISTRATION ORDER' THEN 'Administration Order'
            WHEN UPPER(TRIM("CompanyStatus")) = 'ADMINISTRATIVE RECEIVER' THEN 'Administrative Receiver'
            WHEN UPPER(TRIM("CompanyStatus")) = 'RECEIVER MANAGER / ADMINISTRATIVE RECEIVER' THEN 'Receiver Manager / Administrative Receiver'
            WHEN UPPER(TRIM("CompanyStatus")) = 'VOLUNTARY ARRANGEMENT / ADMINISTRATIVE RECEIVER' THEN 'Voluntary Arrangement / Administrative Receiver'
            WHEN UPPER(TRIM("CompanyStatus")) = 'VOLUNTARY ARRANGEMENT / RECEIVER MANAGER' THEN 'Voluntary Arrangement / Receiver Manager'
            ELSE TRIM("CompanyStatus")
        END AS company_status,

        COALESCE(TRIM("CompanyCategory"), 'Unknown') AS company_category,
        TRIM("RegAddress.AddressLine1") AS address_line_1,
        TRIM("RegAddress.PostTown")     AS post_town,
        UPPER(TRIM("RegAddress.PostCode")) AS postcode,
        CASE
            WHEN "RegAddress.PostCode" IS NULL OR TRIM("RegAddress.PostCode") = '' THEN 'MISSING'
            ELSE COALESCE(NULLIF(regexp_extract(UPPER(TRIM("RegAddress.PostCode")), '^([A-Z]{{1,2}})[0-9]', 1), ''), 'INVALID')
        END AS postcode_area,

        TRIM("SICCode.SicText_1") AS sic_raw,
        CASE
            WHEN "SICCode.SicText_1" IS NULL OR TRIM("SICCode.SicText_1") = '' OR TRIM("SICCode.SicText_1") = 'None Supplied' THEN 'MISSING'
            WHEN TRIM("SICCode.SicText_1") LIKE '99999%' THEN '99999 - Dormant'
            ELSE LEFT(TRIM("SICCode.SicText_1"), 2)
        END AS sic_division,

        "IncorporationDate"       AS incorporation_date,
        YEAR("IncorporationDate") AS inc_year,
        "Accounts.NextDueDate"    AS accounts_next_due,
        "ConfStmtNextDueDate"     AS conf_stmt_next_due,

        -- Normalized address key for shared/virtual office clustering
        UPPER(CONCAT_WS(' | ',
            NULLIF(TRIM("RegAddress.AddressLine1"), ''),
            NULLIF(TRIM("RegAddress.PostCode"), '')
        )) AS address_key
    FROM read_parquet('{SOURCE_PARQUET.as_posix()}')
),
addr_counts AS (
    SELECT address_key, COUNT(*) AS companies_at_address
    FROM base
    WHERE address_key != ''
    GROUP BY address_key
),
name_counts AS (
    SELECT base_name_norm, COUNT(*) AS name_cluster_size
    FROM base
    WHERE base_name_norm != ''
    GROUP BY base_name_norm
),
flags AS (
    SELECT
        b.*,
        COALESCE(a.companies_at_address, 1) AS companies_at_address,
        COALESCE(n.name_cluster_size, 1)    AS name_cluster_size,

        -- Completeness Flags (1 = defect)
        CASE WHEN b.postcode IS NULL OR b.postcode = '' THEN 1 ELSE 0 END AS flag_missing_postcode,
        CASE WHEN b.sic_division = 'MISSING' THEN 1 ELSE 0 END            AS flag_missing_sic,
        CASE WHEN b.incorporation_date IS NULL THEN 1 ELSE 0 END          AS flag_missing_inc_date,
        CASE WHEN b.company_status = 'Unknown' THEN 1 ELSE 0 END          AS flag_missing_status,

        -- Validity & Uniqueness Flags (1 = defect)
        CASE WHEN b.postcode IS NOT NULL AND b.postcode != ''
              AND NOT regexp_matches(b.postcode, '^[A-Z]{{1,2}}[0-9][A-Z0-9]?\\s?[0-9][A-Z]{{2}}$')
             THEN 1 ELSE 0 END AS flag_invalid_postcode,
        CASE WHEN NOT regexp_matches(COALESCE(UPPER(b.company_number), ''), '^[A-Z0-9]{{8}}$')
             THEN 1 ELSE 0 END AS flag_invalid_company_number,
        CASE WHEN regexp_matches(COALESCE(b.company_name_raw, ''), '^[^A-Za-z0-9]|  +')
               OR (LENGTH(COALESCE(b.company_name_raw, '')) - LENGTH(REPLACE(COALESCE(b.company_name_raw, ''), '"', ''))) % 2 = 1
             THEN 1 ELSE 0 END AS flag_name_hygiene,
        CASE WHEN COALESCE(n.name_cluster_size, 1) > 1 THEN 1 ELSE 0 END AS flag_duplicate_name,

        -- Compliance & Risk Flags (1 = risk)
        CASE WHEN b.company_status LIKE 'Active%' AND b.accounts_next_due < DATE '{SNAPSHOT_DATE}' THEN 1 ELSE 0 END AS flag_overdue_accounts,
        CASE WHEN b.company_status LIKE 'Active%' AND b.conf_stmt_next_due < DATE '{SNAPSHOT_DATE}' THEN 1 ELSE 0 END AS flag_overdue_confstmt,
        CASE WHEN b.company_status NOT IN ('Active', 'Unknown') THEN 1 ELSE 0 END AS flag_distressed_status,
        CASE WHEN b.sic_division = '99999 - Dormant' THEN 1 ELSE 0 END AS flag_dormant_sic,
        CASE WHEN COALESCE(a.companies_at_address, 1) >= 50 THEN 1 ELSE 0 END AS flag_virtual_office_cluster
    FROM base b
    LEFT JOIN addr_counts a ON b.address_key = a.address_key
    LEFT JOIN name_counts n ON b.base_name_norm = n.base_name_norm
)
SELECT
    *,
    -- Weighted DQ Score (0 to 100)
    GREATEST(0, 100
        - (flag_missing_postcode * 20)
        - (flag_missing_sic * 20)
        - (flag_missing_inc_date * 15)
        - (flag_missing_status * 15)
        - (flag_invalid_postcode * 10)
        - (flag_name_hygiene * 5)
        - (flag_duplicate_name * 5)
        - (flag_overdue_accounts * 10)
        - (flag_overdue_confstmt * 5)
    ) AS dq_score,

    CASE
        WHEN flag_invalid_company_number = 1 OR flag_missing_status = 1 OR flag_missing_inc_date = 1
             OR (flag_overdue_accounts = 1 AND flag_overdue_confstmt = 1 AND (flag_missing_sic = 1 OR flag_missing_postcode = 1)) THEN 'Critical'
        WHEN flag_distressed_status = 1 OR (flag_overdue_accounts = 1 AND flag_overdue_confstmt = 1) THEN 'High'
        WHEN flag_missing_postcode = 1 OR flag_missing_sic = 1 OR flag_overdue_accounts = 1 OR flag_overdue_confstmt = 1 OR flag_duplicate_name = 1 THEN 'Medium'
        ELSE 'Low'
    END AS risk_tier
FROM flags;
""")

# ---------------------------------------------------------
# 2. Export Gold Star Schema Tables for Power BI (7 Tables)
# ---------------------------------------------------------

# A. Dimension: Status
con.execute(f"""
COPY (
    SELECT DISTINCT
        company_status,
        CASE
            WHEN company_status = 'Active' THEN 'Healthy'
            WHEN company_status LIKE '%Strike off%' THEN 'Strike-Off Risk'
            WHEN company_status = 'Unknown' THEN 'Data Defect'
            ELSE 'Insolvency / Distressed'
        END AS status_group
    FROM scored_companies
) TO '{(GOLD_DIR / "dim_status.parquet").as_posix()}' (FORMAT PARQUET);
""")

# B. Dimension: Geography (Postcode Area)
con.execute(f"""
COPY (
    SELECT DISTINCT postcode_area
    FROM scored_companies
) TO '{(GOLD_DIR / "dim_geography.parquet").as_posix()}' (FORMAT PARQUET);
""")

# C. Dimension: SIC Division
con.execute(f"""
COPY (
    SELECT DISTINCT sic_division
    FROM scored_companies
) TO '{(GOLD_DIR / "dim_sic.parquet").as_posix()}' (FORMAT PARQUET);
""")

# D. Fact (Aggregated): Gold DQ Summary (100% of 5.7M companies)
con.execute(f"""
COPY (
    SELECT
        company_status,
        postcode_area,
        sic_division,
        COALESCE(inc_year, -1)              AS inc_year,
        risk_tier,
        COUNT(*)                            AS company_count,
        SUM(dq_score)                       AS sum_dq_score,
        SUM(flag_missing_postcode)          AS missing_postcode_cnt,
        SUM(flag_invalid_postcode)          AS invalid_postcode_cnt,
        SUM(flag_missing_sic)               AS missing_sic_cnt,
        SUM(flag_invalid_company_number)    AS invalid_company_number_cnt,
        SUM(flag_dormant_sic)               AS dormant_sic_cnt,
        SUM(flag_name_hygiene)              AS name_hygiene_cnt,
        SUM(flag_duplicate_name)            AS duplicate_name_cnt,
        SUM(flag_overdue_accounts)          AS overdue_accounts_cnt,
        SUM(flag_overdue_confstmt)          AS overdue_confstmt_cnt,
        SUM(flag_virtual_office_cluster)    AS virtual_office_cnt
    FROM scored_companies
    GROUP BY 1, 2, 3, 4, 5
) TO '{(GOLD_DIR / "gold_dq_summary.parquet").as_posix()}' (FORMAT PARQUET);
""")

# E. Fact (Row-Level): Stewardship Remediation Queue (Critical Exceptions)
con.execute(f"""
COPY (
    SELECT
        company_number,
        flag_invalid_company_number,
        company_name_raw,
        company_status,
        postcode,
        postcode_area,
        sic_raw,
        sic_division,
        incorporation_date,
        accounts_next_due,
        conf_stmt_next_due,
        dq_score,
        risk_tier,
        CONCAT_WS('; ',
            CASE WHEN flag_invalid_company_number = 1 THEN 'Invalid Company Number' END,
            CASE WHEN flag_missing_status = 1 THEN 'Missing Status' END,
            CASE WHEN flag_missing_inc_date = 1 THEN 'Missing Inc Date' END,
            CASE WHEN flag_missing_sic = 1 THEN 'Missing SIC' END,
            CASE WHEN flag_missing_postcode = 1 THEN 'Missing Postcode' END,
            CASE WHEN flag_invalid_postcode = 1 THEN 'Invalid Postcode' END,
            CASE WHEN flag_name_hygiene = 1 THEN 'Name Hygiene' END,
            CASE WHEN flag_duplicate_name = 1 THEN 'Duplicate Name' END,
            CASE WHEN flag_overdue_accounts = 1 THEN 'Overdue Accounts' END,
            CASE WHEN flag_overdue_confstmt = 1 THEN 'Overdue ConfStmt' END
        ) AS defect_summary
    FROM scored_companies
    WHERE risk_tier = 'Critical'
    ORDER BY dq_score ASC, accounts_next_due ASC
    LIMIT 50000
) TO '{(GOLD_DIR / "gold_remediation_queue.parquet").as_posix()}' (FORMAT PARQUET);
""")

# F. Fact (Clusters): Top Shared / Virtual Office Address Clusters (50+ companies)
con.execute(f"""
COPY (
    SELECT
        address_key,
        ANY_VALUE(address_line_1)   AS address_line_1,
        ANY_VALUE(post_town)        AS post_town,
        ANY_VALUE(postcode)         AS postcode,
        ANY_VALUE(postcode_area)    AS postcode_area,
        COUNT(*)                    AS companies_at_address,
        SUM(flag_overdue_accounts)  AS overdue_accounts_cnt,
        SUM(flag_distressed_status) AS distressed_cnt,
        ROUND(AVG(dq_score), 2)     AS avg_dq_score
    FROM scored_companies
    WHERE address_key != ''
    GROUP BY address_key
    HAVING COUNT(*) >= 50
    ORDER BY companies_at_address DESC
) TO '{(GOLD_DIR / "gold_address_clusters.parquet").as_posix()}' (FORMAT PARQUET);
""")

# G. Fact (Clusters): Normalized Duplicate Company Name Clusters (17,310 clusters)
con.execute(f"""
COPY (
    SELECT
        base_name_norm,
        COUNT(*)                                                    AS cluster_size,
        STRING_AGG(DISTINCT company_name_raw, ' | ')                AS registered_variants,
        COUNT(DISTINCT postcode_area)                               AS distinct_postcode_areas,
        SUM(CASE WHEN company_status = 'Active' THEN 1 ELSE 0 END)  AS active_cnt,
        SUM(flag_distressed_status)                                 AS distressed_cnt,
        ROUND(AVG(dq_score), 2)                                     AS avg_dq_score
    FROM scored_companies
    WHERE base_name_norm != ''
    GROUP BY base_name_norm
    HAVING COUNT(*) > 1
    ORDER BY cluster_size DESC
) TO '{(GOLD_DIR / "gold_duplicate_names.parquet").as_posix()}' (FORMAT PARQUET);
""")

# Verification Summary
summary = con.execute(f"""
    SELECT
        SUM(company_count) AS total_companies,
        ROUND(SUM(sum_dq_score) * 1.0 / SUM(company_count), 2) AS overall_dq_score,
        SUM(missing_sic_cnt) AS missing_sic_total,
        SUM(invalid_company_number_cnt) AS invalid_company_number_total,
        SUM(missing_postcode_cnt) AS missing_postcode_total,
        SUM(duplicate_name_cnt) AS duplicate_name_total,
        SUM(overdue_accounts_cnt) AS overdue_accounts_total,
        SUM(overdue_confstmt_cnt) AS overdue_confstmt_total
    FROM read_parquet('{(GOLD_DIR / "gold_dq_summary.parquet").as_posix()}')
""").df().T

print("\n--- Gold Layer Build Complete (7 Parquet Tables) ---")
print(summary)