ETL Modernization Analyzer
===========================

.. toctree::
   :maxdepth: 2
   :caption: Contents

   modules/core
   modules/parsers
   modules/agents
   modules/llm
   modules/observability
   modules/prompts
   modules/models

Overview
--------

The **ETL Modernization Analyzer** is a multi-agent AI platform that converts
legacy ETL workloads (DataStage, Ab Initio, Apache Beam, Apache Airflow) into
structured migration intelligence targeting Databricks Lakehouse.

Architecture
------------

.. code-block:: text

   CLI (cli.py)
       │
   Orchestrator (agents/orchestrator.py)
       │
   ┌───┴──────────────────────────────────────┐
   │  IngestorAgent   → file discovery        │
   │  AnalyzerAgent   → deterministic parsing │
   │  ClassifierAgent → LLM pattern detection │
   │  ScorerAgent     → complexity scoring    │
   │  EnrichmentAgent → LLM enrichment        │
   │  ReportAgent     → output generation     │
   └───────────────────────────────────────────┘

Quick start
-----------

.. code-block:: bash

   # Install
   pip install -e ".[dev]"

   # Configure
   cp .env.example .env
   # Edit .env: set LLM_PROVIDER and API key

   # Analyze DataStage exports
   python cli.py analyze --file-type DataStage --input-dir ./exports

   # Run tests
   pytest tests/ -v

Indices and tables
------------------

* :ref:`genindex`
* :ref:`modindex`
* :ref:`search`
