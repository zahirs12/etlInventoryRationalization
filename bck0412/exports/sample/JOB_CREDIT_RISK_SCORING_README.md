# JOB_CREDIT_RISK_SCORING

**Complexity:** Complex  
**Stages:** 11 | **Sources:** 3 (CUSTOMER_FINANCIALS + LOAN_HISTORY + REF_CRM_SEGMENTS) | **Targets:** 1

## Overview
Joins customer financial data with loan history, enriches with CRM segment, computes a composite risk score from multiple financial indicators, classifies into four risk bands, aggregates by segment and band, and loads into the risk mart.

## Pipeline Diagram
```
SRC_FIN (OracleConnector — RISK.CUSTOMER_FINANCIALS)
    │
    ├── JOIN_DATA (Join — Inner on CUST_ID)
    │
SRC_LOANS (OracleConnector — LENDING.LOAN_HISTORY)
    │
    ▼
JOIN_DATA ──→ LKP_SEGMENT (Lookup — REF_CRM_SEGMENTS on CUST_ID)
    │
    ▼
TRF_SCORE (Transformer)
  • DEBT_RATIO → ARITHMETIC (TOTAL_DEBT / ANNUAL_INCOME)
  • RISK_SCORE → ARITHMETIC (weighted formula across 4 factors)
  • RISK_BAND  → CONDITIONAL (LOW / MEDIUM / HIGH / CRITICAL)
    │
    ▼
AGG_SEGMENT (Aggregator — groupBy SEGMENT, RISK_BAND)
  • CUST_COUNT     → COUNT(CUST_ID)
  • AVG_RISK_SCORE → AVG(RISK_SCORE)
  • AVG_DEBT_RATIO → AVG(DEBT_RATIO)
    │
    ▼
FILT_MIN (Filter — CUST_COUNT >= 5)
    │
    ▼
SRT_OUT (Sort — SEGMENT, RISK_BAND ASC)
    │
    ▼
TGT_SUMMARY (DB2Connector — RISK_MART.SEGMENT_RISK_SUMMARY)
```

## Key Derivations
| Column | Derivation |
|--------|-----------|
| DEBT_RATIO | TOTAL_DEBT / NULLIF(ANNUAL_INCOME, 0) |
| RISK_SCORE | (MISSED_PAYMENTS×10) + (DEFAULT_COUNT×20) − (CREDIT_AGE_YR×2) + (DEBT_RATIO×15) |
| RISK_BAND | <20→LOW / <50→MEDIUM / <80→HIGH / else CRITICAL |
