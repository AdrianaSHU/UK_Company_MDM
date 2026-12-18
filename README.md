# UK Company Master Data Governance Suite

An end-to-end UK Companies House master data quality project that builds a governed Gold data layer and a Power BI reporting experience.

## Contents

- `scripts/build_gold_mdm.py` — transforms the bronze company dataset into the Gold star-schema and remediation outputs.
- `notebooks/01_data_explorer.ipynb` — exploratory analysis and pipeline data checks.
- `powerbi/` — Power BI report and UK company governance theme.
- `images/` — architecture, data model, and dashboard screenshots.
- `data/gold/` — versioned dimensional and fact Parquet outputs.
- `sql/` — reserved for reusable SQL assets.

## Gold outputs

The build produces:

- `dim_status.parquet`
- `dim_geography.parquet`
- `dim_sic.parquet`
- `gold_dq_summary.parquet`
- `gold_remediation_queue.parquet`
- `gold_address_clusters.parquet`
- `gold_duplicate_names.parquet`

## Run the pipeline

The source dataset is intentionally excluded from Git. Place it at `data/bronze/companies.parquet`, or use `data/gold/companies.parquet` as a fallback.

```powershell
.venv\Scripts\python.exe scripts\build_gold_mdm.py
```

## Power BI

Open `powerbi/mdmBI.pbix` in Power BI Desktop and use `powerbi/uk_company_governance_theme.json` to apply the governance theme.

## Data notes

The source and bronze datasets are ignored by Git because they contain large or source data files. Generated Gold files remain in the repository for reporting and review.
