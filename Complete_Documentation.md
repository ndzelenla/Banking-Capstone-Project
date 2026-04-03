# Bank Transaction Pipeline - Operations Manual

## Overview
This document provides comprehensive operational guidance for the Bank Transaction Pipeline, including architecture, deployment, monitoring, troubleshooting, and disaster recovery procedures.

## Table of Contents
1. [System Architecture](#system-architecture)
2. [Component Descriptions](#component-descriptions)
3. [Deployment Procedures](#deployment-procedures)
4. [Operational Tasks](#operational-tasks)
5. [Monitoring & Alerting](#monitoring--alerting)
6. [Troubleshooting Guide](#troubleshooting-guide)
7. [Disaster Recovery](#disaster-recovery)
8. [Performance Tuning](#performance-tuning)
9. [Security Considerations](#security-considerations)
10. [Runbooks](#runbooks)

---


### Data Flow
1. **Ingestion**: 10 banks send transactions to Kafka topics
2. **Streaming**: Spark reads from Kafka, validates, enriches, and transforms
3. **Storage**: Data written to Azure Data Lake (Parquet) and Snowflake staging
4. **Transformation**: dBT transforms raw data into analytics-ready models
5. **Reporting**: Power BI dashboards consume from Snowflake mart

---

## Component Descriptions

### Kafka Cluster
- **Purpose**: Message queuing and streaming
- **Topics**:
  - `bank-transactions`: Main transaction stream (10 partitions)
  - `fraud-alerts`: High-risk transactions (5 partitions)
  - `daily-aggregates`: Daily summary data (3 partitions)
  - `dead-letter-queue`: Failed messages (3 partitions)
- **Retention**: 7-90 days depending on topic
- **Consumer Group**: `bank-transaction-consumer`

### Spark Streaming
- **Purpose**: Real-time processing and enrichment
- **Processing Logic**:
  - Schema validation
  - Currency conversion to USD
  - Risk flagging (amount > $50K or flagged branch)
  - 5-minute window aggregations
- **Checkpointing**: Azure Storage for fault tolerance

### Snowflake
- **Warehouses**:
  - `STREAMING_WH`: Medium - for streaming writes
  - `TRANSFORM_WH`: Large - for dBT transformations
  - `REPORTING_WH`: Medium - for dashboard queries
- **Schemas**:
  - `STAGING`: Raw validated transactions
  - `MART`: Transformed analytics models
  - `REPORTS`: Aggregated views for dashboards
  - `OPS`: Operational metrics

### dBT Models
- **Staging Models**: Clean and standardize data
- **Mart Models**: Fact and dimension tables
- **Tests**: Data quality validation

---

## Deployment Procedures

### Prerequisites
- Docker and Docker Compose
- Python 3.9+
- Java 11+
- Access to Azure Storage account
- Snowflake account with ADMIN privileges

### Initial Deployment

1. **Clone Repository**
```bash
git clone https://github.com/central-bank/pipeline.git
cd pipeline