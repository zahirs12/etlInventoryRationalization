# JOB_ENERGY_CONSUMPTION_REPORT

**Complexity:** Medium  
**Stages:** 7 | **Sources:** 2 (METER_READINGS + REF_TARIFFS) | **Targets:** 1

## Overview
Reads utility meter readings, looks up tariff rate, calculates energy cost, bands usage into LOW/MEDIUM/HIGH, aggregates monthly totals per site and tariff, and loads into the utilities mart.

## Pipeline Diagram
```
SRC_ORA (OracleConnector — UTILITIES.METER_READINGS)
    │
    ├──→ LKP_TARIFF (Lookup — REF_TARIFFS on TARIFF_CODE)
    │
    ▼
TRF_COST (Transformer)
  • ENERGY_COST → ARITHMETIC (KWH_USAGE * RATE_PER_KWH)
  • USAGE_BAND  → CONDITIONAL (<500→LOW / <2000→MEDIUM / else HIGH)
  • READ_MONTH  → TYPE_CONVERSION (TO_DATE YYYY-MM)
    │
    ▼
FILT_VALID (Filter — KWH_USAGE > 0)
    │
    ▼
AGG_SITE (Aggregator — groupBy READ_MONTH, SITE_ID, TARIFF_NAME)
  • TOTAL_KWH  → SUM(KWH_USAGE)
  • TOTAL_COST → SUM(ENERGY_COST)
    │
    ▼
SRT_OUT (Sort — READ_MONTH, SITE_ID ASC)
    │
    ▼
TGT_DB2 (DB2Connector — UTILITIES_MART.MONTHLY_ENERGY_SUMMARY)
```

## Columns
| Column | Type | Derivation |
|--------|------|-----------|
| READ_MONTH | DATE | TO_DATE(READ_DATE, 'YYYY-MM') |
| SITE_ID | INT | Direct pass-through |
| TARIFF_NAME | VARCHAR | Lookup from REF_TARIFFS |
| TOTAL_KWH | DECIMAL | SUM(KWH_USAGE) |
| TOTAL_COST | DECIMAL | SUM(KWH_USAGE * RATE_PER_KWH) |
