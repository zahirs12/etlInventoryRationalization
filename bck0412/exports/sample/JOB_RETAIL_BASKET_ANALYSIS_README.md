# JOB_RETAIL_BASKET_ANALYSIS

**Complexity:** Complex  
**Stages:** 12 | **Sources:** 4 (BASKET_ITEMS + CUSTOMER_SEGMENTS + REF_PRODUCTS + REF_CHANNELS) | **Targets:** 1

## Overview
Joins basket transaction data with customer segmentation, enriches product category and channel grouping via lookups, calculates line values, aggregates monthly basket metrics by segment/category/channel, and loads into the retail mart.

## Pipeline Diagram
```
SRC_TXN (RETAIL.BASKET_ITEMS) ──┐
                                   ├── JOIN_SEG (Left Join on CUST_ID)
SRC_SEG (CRM.CUSTOMER_SEGMENTS) ──┘
    ├──→ LKP_PROD    (Lookup — REF_PRODUCTS on PROD_ID)
    ├──→ LKP_CHANNEL (Lookup — REF_CHANNELS on CHANNEL)
    ▼
TRF_BASKET (Transformer)
  • LINE_VALUE    → ARITHMETIC (QTY × UNIT_PRICE)
  • TXN_MONTH    → TYPE_CONVERSION
  • SEGMENT      → NVL default 'UNKNOWN'
    │
    ▼
AGG_BASKET (groupBy TXN_MONTH, SEGMENT, LTV_BAND, CATEGORY, CHANNEL_GROUP)
  • TOTAL_REVENUE  → SUM(LINE_VALUE)
  • BASKET_COUNT   → COUNT(DISTINCT BASKET_ID)
  • AVG_BASKET_VAL → AVG(LINE_VALUE)
    │
    ▼
FILT_MIN (BASKET_COUNT >= 10) → SRT_OUT → TGT_DB2 (RETAIL_MART.BASKET_SEGMENT_SUMMARY)
```
