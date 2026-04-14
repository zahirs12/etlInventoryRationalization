# JOB_EMPLOYEE_LOAD

**Complexity:** Simple  
**Stages:** 3 | **Sources:** 1 | **Targets:** 1

## Overview
Reads employee records from a CSV flat file and loads them directly into a DB2 HR table with basic field-to-field mapping. No transformation logic applied.

## Pipeline Diagram
```
SRC_CSV (SequentialFileConnector — /data/hr/employees.csv)
    │
    ▼
TRF_MAP (Transformer — direct field mapping)
    │
    ▼
TGT_DB2 (DB2Connector — HR.EMPLOYEES)
```

## Stages
| Stage | Type | Description |
|-------|------|-------------|
| SRC_CSV | SequentialFileConnector | Reads employees.csv |
| TRF_MAP | Transformer | Pass-through field mapping only |
| TGT_DB2 | DB2Connector | Writes to HR.EMPLOYEES |

## Columns
| Column | Type | Nullable | Notes |
|--------|------|----------|-------|
| EMP_ID | INT | No | Primary key |
| EMP_NAME | VARCHAR | Yes | Employee full name |
| DEPT_CODE | VARCHAR | Yes | Department code |
| SALARY | DECIMAL | Yes | Base salary |
