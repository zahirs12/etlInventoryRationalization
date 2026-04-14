# JOB_ENTERPRISE_360_CUSTOMER_PROFILE

**Complexity:** Very Complex  
**Stages:** 22 | **Sources:** 7 (CRM + FINANCE + SALES + SUPPORT + DIGITAL + REF_SEGMENTS + REF_CHURN_MODEL) | **Targets:** 2

## Overview
Builds a comprehensive 360-degree customer profile by joining five operational systems (CRM, Finance, Sales, Support, Web), enriching with segment and ML churn-score lookups, computing a multi-factor composite score, deduplicating, splitting output to a full profile table and a segment summary. Represents enterprise-grade ETL with 5 sequential left joins, 2 lookups, complex multi-weighted scoring formula, deduplication, and dual targets.

## Pipeline Diagram
```
SRC_CRM    (CRM.CUSTOMERS)           ──┐
SRC_LTV    (FINANCE.CUSTOMER_LTV)    ──┤ JOIN_CRM_LTV (Left on CUST_ID)
SRC_ORDERS (SALES.ORDER_SUMMARY)     ──┤ JOIN_ORDERS  (Left on CUST_ID)
SRC_SUPPORT(SUPPORT.TICKET_SUMMARY)  ──┤ JOIN_SUPPORT (Left on CUST_ID)
SRC_WEB    (DIGITAL.WEB_ENGAGEMENT)  ──┘ JOIN_WEB     (Left on CUST_ID)
    │
    ├──→ LKP_SEGMENT     (Lookup — REF_SEGMENTS on SEGMENT_ID)
    ├──→ LKP_CHURN_SCORE (Lookup — REF_CHURN_MODEL on CUST_ID)
    │
    ▼
TRF_PROFILE (Transformer — 13 derived columns)
  • FULL_NAME        → STRING_OPERATION (TRIM + concat)
  • EMAIL            → STRING_OPERATION (LOWER + TRIM)
  • TENURE_DAYS      → ARITHMETIC (DAYS_BETWEEN(ACQUIRED_DATE, TODAY))
  • ENGAGEMENT_SCORE → ARITHMETIC (SESSION×2 + EMAIL_OPENS×3 + ORDERS×5)
  • HEALTH_SCORE     → ARITHMETIC (AVG_CSAT×10 - OPEN_TICKETS×5)
  • COMPOSITE_SCORE  → ARITHMETIC (LTV×0.4 + ENG×0.3 + HEALTH×0.2 + CHURN×0.1)
  • PROFILE_BAND     → CONDITIONAL (CHAMPION/LOYAL/POTENTIAL/AT_RISK/LAPSED)
  • DAYS_SINCE_ORDER → ARITHMETIC (DAYS_BETWEEN(LAST_ORDER, TODAY))
    │
    ▼
FILT_ACTIVE (Filter — TENURE_DAYS >= 0)
    │
    ▼
DEDUP_CUST (Remove_Duplicates — keyCol=CUST_ID, keep=First)
    │
    ├──→ SRT_PROFILE (Sort — COMPOSITE_SCORE DESC)
    │         └──→ TGT_PROFILE  (DB2 — CRM_MART.CUSTOMER_360_PROFILE)
    │
    └──→ AGG_SEGMENT (Aggregator — groupBy SEGMENT_NAME, TIER, PROFILE_BAND)
              └──→ TGT_SEGMENT (DB2 — CRM_MART.SEGMENT_PROFILE_SUMMARY)
```

## Stages (22 total)
| Stage | Type | Description |
|-------|------|-------------|
| SRC_CRM | OracleConnector | Core customer demographics |
| SRC_LTV | OracleConnector | Lifetime value and revenue |
| SRC_ORDERS | OracleConnector | Order history summary |
| SRC_SUPPORT | OracleConnector | Support ticket summary |
| SRC_WEB | OracleConnector | Digital engagement metrics |
| JOIN_CRM_LTV | Join (Left) | CRM + LTV on CUST_ID |
| JOIN_ORDERS | Join (Left) | + Order summary on CUST_ID |
| JOIN_SUPPORT | Join (Left) | + Support summary on CUST_ID |
| JOIN_WEB | Join (Left) | + Web engagement on CUST_ID |
| LKP_SEGMENT | Lookup | Segment name and tier |
| LKP_CHURN_SCORE | Lookup | ML churn probability |
| TRF_PROFILE | Transformer | 13-column derivation including composite score |
| FILT_ACTIVE | Filter | Removes invalid tenure records |
| DEDUP_CUST | Remove_Duplicates | Ensures one row per customer |
| SRT_PROFILE | Sort | Orders by composite score descending |
| AGG_SEGMENT | Aggregator | Segment-level averages |
| TGT_PROFILE | DB2Connector | Full 360 profile mart |
| TGT_SEGMENT | DB2Connector | Segment summary mart |

## Key Derivations
| Column | Derivation |
|--------|-----------|
| TENURE_DAYS | DAYS_BETWEEN(ACQUIRED_DATE, CURRENT_DATE) |
| ENGAGEMENT_SCORE | SESSION_COUNT×2 + EMAIL_OPENS×3 + ORDER_COUNT×5 |
| HEALTH_SCORE | AVG_CSAT×10 − OPEN_TICKETS×5 |
| COMPOSITE_SCORE | LTV×0.4 + ENGAGEMENT×0.3 + HEALTH×0.2 + (1−CHURN)×100×0.1 |
| PROFILE_BAND | ≥80→CHAMPION / ≥60→LOYAL / ≥40→POTENTIAL / ≥20→AT_RISK / else LAPSED |
