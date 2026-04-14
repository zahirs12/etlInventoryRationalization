# JOB_SALES_REP_COMMISSION

**Complexity:** Medium  
**Stages:** 7 | **Sources:** 2 (TRANSACTIONS + REF_COMMISSION_RATES) | **Targets:** 1

## Overview
Reads sales transactions, looks up commission rate and rep name, calculates monthly commission per rep, filters to commissions above £100, and loads the summary into the sales mart.

## Pipeline Diagram
```
SRC_ORA (OracleConnector — SALES.TRANSACTIONS)
    │
    ├──→ LKP_RATE (Lookup — REF_COMMISSION_RATES on REP_ID)
    │
    ▼
TRF_COMM (Transformer)
  • TXN_MONTH  → TYPE_CONVERSION (TO_DATE YYYY-MM)
  • COMMISSION → ARITHMETIC (TXN_VALUE * COMM_RATE)
    │
    ▼
AGG_REP (Aggregator — groupBy REP_ID, REP_NAME, TXN_MONTH)
  • TOTAL_COMM → SUM(COMMISSION)
  • TXN_COUNT  → COUNT(TXN_ID)
    │
    ▼
FILT_MIN (Filter — TOTAL_COMM > 100)
    │
    ▼
SRT_OUT (Sort — TXN_MONTH, REP_ID ASC)
    │
    ▼
TGT_DB2 (DB2Connector — SALES_MART.REP_COMMISSION_SUMMARY)
```

## Stages
| Stage | Type | Description |
|-------|------|-------------|
| SRC_ORA | OracleConnector | Reads SALES.TRANSACTIONS |
| LKP_RATE | Lookup | Resolves COMM_RATE and REP_NAME |
| TRF_COMM | Transformer | Calculates COMMISSION per transaction |
| AGG_REP | Aggregator | Sums commission and counts transactions per rep/month |
| FILT_MIN | Filter | Keeps reps with TOTAL_COMM > 100 |
| SRT_OUT | Sort | Sorts by TXN_MONTH then REP_ID |
| TGT_DB2 | DB2Connector | Writes to SALES_MART.REP_COMMISSION_SUMMARY |
