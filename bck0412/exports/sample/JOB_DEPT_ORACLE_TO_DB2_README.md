# JOB_DEPT_ORACLE_TO_DB2

**Complexity:** Simple  
**Stages:** 2 | **Sources:** 1 | **Targets:** 1

## Overview
Direct table-copy job replicating HR.DEPARTMENTS from Oracle into a DB2 replica schema. No transformations, filters, or lookups — pure read and write.

## Pipeline Diagram
```
SRC_ORA (OracleConnector — HR.DEPARTMENTS)
    │
    ▼
TGT_DB2 (DB2Connector — HR_REPLICA.DEPARTMENTS)
```

## Stages
| Stage | Type | Description |
|-------|------|-------------|
| SRC_ORA | OracleConnector | Reads HR.DEPARTMENTS |
| TGT_DB2 | DB2Connector | Writes to HR_REPLICA.DEPARTMENTS |

## Columns
| Column | Type | Notes |
|--------|------|-------|
| DEPT_ID | INT | Department primary key |
| DEPT_NAME | VARCHAR | Department name |
| MGR_ID | INT | Manager employee ID |
| LOC_ID | INT | Location ID |
