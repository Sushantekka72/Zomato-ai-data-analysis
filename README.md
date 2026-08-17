# 🍽️ Zomato AI Data Engineering — End-to-End Data Pipeline

An end-to-end **batch data engineering and AI analytics project** that transforms Zomato-style food delivery data from raw CSV files into a production-style analytical platform using **Amazon S3, Snowflake, dbt, Apache Airflow, OpenAI, and Streamlit**.

The pipeline follows a modern **Medallion Architecture (Bronze → Silver → Gold)** and demonstrates cloud data ingestion, warehouse transformation, incremental processing, orchestration, data quality testing, LLM enrichment, RAG, and natural-language SQL analytics.

> 🎥 **Video Walkthrough:** [Watch the full project tutorial on YouTube](https://youtu.be/kYwaNMQ3XT8?si=Ge8ilVxkmGQS6iIg)

---

## 🏗️ Architecture

```text
                         ZOMATO / FOOD DELIVERY DATA
                                      │
                                      ▼
                              Local CSV Files
                                      │
                                      ▼
                               Amazon S3
                              Data Lake
                                      │
                                      ▼
                        Snowflake Storage Integration
                              (Keyless IAM)
                                      │
                                      ▼
                         ┌────────────────────┐
                         │  Snowflake RAW     │
                         │  Bronze Layer      │
                         │  COPY INTO         │
                         └─────────┬──────────┘
                                   │
                                   ▼
                         ┌────────────────────┐
                         │ Snowflake STAGING  │
                         │ Silver Layer       │
                         │ dbt Transformations│
                         └─────────┬──────────┘
                                   │
                                   ▼
                         ┌────────────────────┐
                         │  Snowflake MARTS   │
                         │  Gold Layer        │
                         │  Facts + Dimensions│
                         └─────────┬──────────┘
                                   │
                    ┌──────────────┴──────────────┐
                    │                             │
                    ▼                             ▼
               Business Marts                AI Layer
                                              │
                                    ┌─────────┼─────────┐
                                    │         │         │
                                    ▼         ▼         ▼
                               LLM Enrich    RAG    Text-to-SQL
                                    │         │         │
                                    └─────────┼─────────┘
                                              │
                                              ▼
                                         Streamlit
                                      AI Applications
```

---

## 🚀 Project Overview

This project implements a complete batch data pipeline:

**CSV → Amazon S3 → Snowflake → dbt → Airflow → OpenAI → Streamlit**

The system processes:

* Restaurant data
* Customer/user data
* Food and menu data
* **10M+ orders**
* **~23M order items**
* **300K customer reviews**

The pipeline automatically loads, cleans, transforms, validates, enriches, and analyzes the data.

---

## 🧰 Tech Stack

| Category         | Technology                            |
| ---------------- | ------------------------------------- |
| Programming      | Python                                |
| Data Processing  | Pandas                                |
| Data Lake        | Amazon S3                             |
| Data Warehouse   | Snowflake                             |
| Transformation   | dbt + dbt-snowflake                   |
| Orchestration    | Apache Airflow 3                      |
| Containerization | Docker                                |
| LLM              | OpenAI `gpt-4o-mini`                  |
| Embeddings       | OpenAI `text-embedding-3-small`       |
| AI Applications  | Streamlit                             |
| Architecture     | Medallion Architecture                |
| Data Modeling    | Star Schema / Fact & Dimension Models |

---

# 📊 Data Pipeline Layers

## 1. Source Layer

The project uses seven CSV datasets:

```text
restaurants.csv
users.csv
food.csv
menu.csv
orders.csv
order_items.csv
reviews.csv
```

The dataset contains:

* Restaurant information
* Customer information
* Food/menu information
* Orders
* Order items
* Customer reviews

The complete dataset is approximately **2.3 GB** and is intentionally not committed to GitHub.

📂 **Dataset + Project Slides:**
[Google Drive Dataset Folder](https://drive.google.com/drive/folders/1FEnGWMHhHzzTUCZOw1-YnH2v3DMuM-rs?usp=sharing)

Place the downloaded CSV files under:

```text
data/
```

---

# ☁️ 2. Amazon S3 — Data Lake

The raw CSV files are uploaded to Amazon S3 using a partitioned folder structure:

```text
s3://<BUCKET>/raw/
│
├── restaurants/
├── users/
├── food/
├── menu/
├── orders/
├── order_items/
└── reviews/
```

S3 acts as the **raw data lake**.

---

# 🔐 3. S3 → Snowflake Integration

Snowflake accesses S3 using a **Storage Integration with AWS IAM**, avoiding hard-coded AWS access keys.

The integration uses:

```text
AWS IAM Role
       ↓
Snowflake Storage Integration
       ↓
External Stage
       ↓
S3 Bucket
```

### AWS IAM Files

```text
aws/iam/
├── s3-read-policy.json
├── snowflake-role-trust-policy-initial.json
└── snowflake-role-trust-policy-final.json
```

### IAM Policy

`s3-read-policy.json`

Provides Snowflake with read-only access to the S3 bucket.

### IAM Role

`snowflake-s3-role`

The role establishes the trust relationship between AWS and Snowflake.

### Important Configuration Sequence

The order is important:

```text
1. Create AWS S3 read policy
          ↓
2. Create IAM role
          ↓
3. Create Snowflake STORAGE INTEGRATION
          ↓
4. Run DESC INTEGRATION
          ↓
5. Obtain IAM User ARN + External ID
          ↓
6. Update AWS role trust policy
          ↓
7. Create Snowflake external stage
```

> ⚠️ Do not recreate the Snowflake storage integration after configuring the AWS trust relationship unless you also update the corresponding external ID/trust configuration.

---

# ❄️ 4. Snowflake — Bronze Layer

The raw CSV files are loaded into:

```text
ZOMATO.RAW
```

using Snowflake's:

```sql
COPY INTO
```

The Snowflake setup scripts are:

```text
snowflake/
├── 01_setup.sql
├── 02_storage_integration.sql
├── 03_stage_and_formats.sql
├── 04_raw_tables.sql
└── 05_copy_into.sql
```

### Script Execution Order

Run the scripts in Snowsight in this order:

```text
01 → 02 → 03 → 04 → 05
```

The Bronze layer contains:

```text
ZOMATO.RAW.RESTAURANTS
ZOMATO.RAW.USERS
ZOMATO.RAW.FOOD
ZOMATO.RAW.MENU
ZOMATO.RAW.ORDERS
ZOMATO.RAW.ORDER_ITEMS
ZOMATO.RAW.REVIEWS
```

---

# 🧹 5. dbt — Silver Layer

dbt transforms the raw Snowflake tables into clean staging views.

```text
ZOMATO.RAW
      │
      ▼
ZOMATO.STAGING
```

The staging layer handles:

* Data type conversion
* Column renaming
* Null handling
* String cleaning
* Email normalization
* Currency parsing
* Delivery status derivation
* Data standardization

For example:

```text
₹ 200  →  200
--     →  NULL
```

The staging models are implemented as dbt views.

---

# 🏆 6. dbt — Gold Layer

The Gold layer contains business-ready analytical models.

```text
ZOMATO.STAGING
       │
       ▼
ZOMATO.MARTS
```

### Dimensions

```text
dim_restaurants
dim_customer
dim_food
dim_date
```

### Fact Tables

```text
fct_orders
fact_order_items
```

The large fact tables use **incremental models** with a MERGE strategy.

Instead of rebuilding millions of rows every time:

```text
First Run
10M rows → Build entire table

Next Run
New rows → Incremental processing
```

This improves performance and reduces unnecessary processing.

---

# 📈 Business Marts

The project creates analytical marts for important business questions.

### Daily City Revenue

Provides:

* GMV
* AOV
* Revenue
* Cancellation rate
* City-level performance

### Restaurant Performance

Analyzes:

* Restaurant revenue
* Order volume
* Average order value
* Customer activity

### Delivery SLA

Analyzes:

* Delivery performance
* p50 delivery time
* p90 delivery time
* City-level performance
* Hourly delivery trends

### Review Insights

Combines customer reviews with AI-generated sentiment and topic information.

---

# 🧪 7. Data Quality & Testing

dbt tests are used to ensure data quality.

Implemented tests include:

```text
unique
not_null
relationships
accepted_values
singular reconciliation tests
```

The main command:

```bash
dbt build
```

runs models and tests according to their dependency order.

---

# 🔄 8. Apache Airflow — Orchestration

Apache Airflow orchestrates the complete batch pipeline.

The main DAG is:

```text
zomato_batch
```

Pipeline:

```text
reload_raw
     ↓
dbt_build_core
     ↓
enrich_reviews
     ↓
dbt_build_ai
```

### Task 1 — reload_raw

Loads new data from S3 into Snowflake RAW tables.

### Task 2 — dbt_build_core

Runs:

```bash
dbt build
```

for the core warehouse models and tests.

### Task 3 — enrich_reviews

Uses OpenAI to process customer reviews.

### Task 4 — dbt_build_ai

Builds the AI-related analytical models.

---

# 🤖 9. AI Layer

The AI layer adds three capabilities.

## A. LLM Review Enrichment

Script:

```text
ai/enrich_reviews.py
```

Customer reviews are sent to OpenAI for structured classification.

Example:

```text
Review:
"The food was great but the delivery was very late."

              ↓

OpenAI

              ↓

Sentiment: Negative
Topic: Delivery
```

The enriched data is stored in:

```text
ZOMATO.AI.REVIEW_ENRICHED
```

The enrichment process is designed to be idempotent and supports a sample limit through:

```text
SAMPLE_N
```

This allows development and testing without processing all 300K reviews.

---

# 💬 B. RAG — Chat With Reviews

Script:

```text
ai/rag_chat.py
```

The RAG application allows users to ask questions about customer reviews.

Example:

```text
"What are customers complaining about regarding delivery?"
```

The process is:

```text
User Question
      ↓
Create Embedding
      ↓
Similarity Search
      ↓
Retrieve Relevant Reviews
      ↓
OpenAI
      ↓
Grounded Answer
      ↓
Review Sources
```

The application runs through Streamlit.

---

# 🗣️ C. Text-to-SQL

Script:

```text
ai/text_to_sql.py
```

Users can query the warehouse using natural language.

Example:

```text
"Which city generated the highest revenue?"
```

The AI generates Snowflake SQL:

```text
Natural Language
       ↓
      LLM
       ↓
SQL Generation
       ↓
SELECT-only Validation
       ↓
Snowflake
       ↓
Result
```

The application restricts generated queries to safe, read-only analytical queries.

---

# 📁 Repository Structure

```text
├── airflow/
│   ├── Dockerfile
│   ├── docker-compose.yaml
│   ├── example.env
│   └── dags/
│       └── zomato_batch.py
│
├── zomato/
│   ├── models/
│   │   ├── staging/
│   │   └── marts/
│   └── macros/
│
├── ai/
│   ├── enrich_reviews.py
│   ├── rag_chat.py
│   ├── text_to_sql.py
│   └── example.env
│
├── snowflake/
│   ├── 01_setup.sql
│   ├── 02_storage_integration.sql
│   ├── 03_stage_and_formats.sql
│   ├── 04_raw_tables.sql
│   └── 05_copy_into.sql
│
├── aws/
│   └── iam/
│       ├── s3-read-policy.json
│       ├── snowflake-role-trust-policy-initial.json
│       └── snowflake-role-trust-policy-final.json
│
├── docs/
│   └── architecture.png
│
└── data/
    └── *.csv
```

---

# ⚙️ Installation & Setup

## Prerequisites

Install:

* Python 3.10+
* Docker Desktop
* Git
* AWS account
* Snowflake account
* OpenAI API key

---

## 1. Clone the Repository

```bash
git clone <YOUR_REPOSITORY_URL>
cd <PROJECT_FOLDER>
```

---

## 2. Download the Dataset

Download the dataset from:

[Google Drive Dataset Folder](https://drive.google.com/drive/folders/1FEnGWMHhHzzTUCZOw1-YnH2v3DMuM-rs?usp=sharing)

Place the CSV files inside:

```text
data/
```

---

# ☁️ 3. Configure AWS

Create an S3 bucket and upload the files using:

```text
raw/<table>/
```

Then configure the IAM policy and role using the files in:

```text
aws/iam/
```

---

# ❄️ 4. Configure Snowflake

Open Snowflake Snowsight.

Run:

```text
snowflake/01_setup.sql
snowflake/02_storage_integration.sql
snowflake/03_stage_and_formats.sql
snowflake/04_raw_tables.sql
snowflake/05_copy_into.sql
```

in that order.

Verify the raw data:

```sql
SELECT COUNT(*)
FROM ZOMATO.RAW.ORDERS;
```

---

# 🐍 5. Configure Python

Create a virtual environment:

```bash
python -m venv .venv
```

### Windows

```bash
.venv\Scripts\activate
```

### Linux/macOS

```bash
source .venv/bin/activate
```

Install dependencies:

```bash
pip install -r requirements.txt
```

---

# 🔧 6. Run dbt

Go to the dbt project:

```bash
cd zomato
```

Configure the Snowflake credentials required by the project.

Then run:

```bash
dbt debug
```

Verify the connection.

Run the core pipeline:

```bash
dbt build --exclude tag:ai
```

---

# 🌬️ 7. Run Airflow

Go to:

```bash
cd airflow
```

Create the environment file:

### Windows

```powershell
Copy-Item example.env .env
```

### Linux/macOS

```bash
cp example.env .env
```

Add your credentials to `.env`:

```text
SNOWFLAKE_ACCOUNT=...
SNOWFLAKE_USER=...
SNOWFLAKE_PASSWORD=...
OPENAI_API_KEY=...
SAMPLE_N=...
```

Build Airflow:

```bash
docker compose build
```

Start the services:

```bash
docker compose up -d
```

Check the containers:

```bash
docker compose ps
```

Open:

```text
http://localhost:8080
```

Find:

```text
zomato_batch
```

Unpause the DAG and trigger it manually.

---

# 🤖 8. Run AI Applications

Set your OpenAI API key.

### Review Enrichment

```bash
python ai/enrich_reviews.py
```

### RAG Chat

```bash
streamlit run ai/rag_chat.py
```

### Text-to-SQL

```bash
streamlit run ai/text_to_sql.py
```

Streamlit will provide a local URL, typically:

```text
http://localhost:8501
```

---

# 🔐 Environment Variables

Never commit credentials to GitHub.

Example:

```text
SNOWFLAKE_ACCOUNT=your_account
SNOWFLAKE_USER=your_username
SNOWFLAKE_PASSWORD=your_password
SNOWFLAKE_DATABASE=ZOMATO
SNOWFLAKE_WAREHOUSE=ZOMATO_WH
SNOWFLAKE_ROLE=DBT_ROLE
OPENAI_API_KEY=your_api_key
SAMPLE_N=100
```

Add `.env` to `.gitignore`:

```text
.env
*.env
```

---

# 📌 Key Engineering Concepts Demonstrated

This project demonstrates practical knowledge of:

* ETL / ELT pipelines
* Data Lake architecture
* Cloud data ingestion
* Amazon S3
* AWS IAM
* Snowflake Storage Integration
* Snowflake External Stages
* `COPY INTO`
* Medallion Architecture
* dbt transformations
* Incremental models
* MERGE strategy
* Fact and dimension modeling
* SCD Type 2
* Data quality testing
* Apache Airflow DAGs
* Docker
* LLM data enrichment
* Embeddings
* Retrieval-Augmented Generation
* Text-to-SQL
* Streamlit
* AI-powered analytics

---

# 🎯 Business Questions Answered

The final platform can answer questions such as:

```text
Which city generates the highest revenue?

Which restaurants have the highest order volume?

What is the average order value by city?

Which cities have the highest cancellation rate?

What time of day has the longest delivery time?

What are customers mainly complaining about?

What percentage of reviews are negative?

Which topics appear most frequently in customer reviews?
```

With Text-to-SQL, users can ask these questions using natural language instead of manually writing SQL.

---

# 📊 Expected Data Flow

```text
                RAW DATA
                   │
                   ▼
              Amazon S3
                   │
                   ▼
          Snowflake RAW
             Bronze
                   │
                   ▼
          dbt STAGING
             Silver
                   │
                   ▼
           dbt MARTS
              Gold
                   │
          ┌────────┴────────┐
          ▼                 ▼
     BI Analytics       AI Analytics
                            │
               ┌────────────┼────────────┐
               ▼            ▼            ▼
           Enrichment      RAG      Text-to-SQL
```

---

# 💡 Why This Project?

This project combines traditional data engineering with modern AI engineering.

Instead of building only a dashboard or only an ML model, the project demonstrates the complete lifecycle:

```text
Data Ingestion
      ↓
Data Storage
      ↓
Data Transformation
      ↓
Data Modeling
      ↓
Data Quality
      ↓
Pipeline Orchestration
      ↓
AI Enrichment
      ↓
RAG
      ↓
Natural Language Analytics
```

This makes the project suitable for demonstrating skills relevant to:

* Data Engineer
* Analytics Engineer
* AI Data Engineer
* Data Analyst
* Junior Data Scientist

---

# 👨‍💻 Author

**Sushant Ekka**

B.Tech — Electronics & Communication Engineering

Interested in:

* Data Engineering
* Data Analytics
* AI/ML
* Cloud Technologies
* Business Intelligence

---

# ⭐ Future Improvements

Potential extensions include:

* Real-time streaming with Kafka
* AWS Lambda-based ingestion
* Snowpipe for automated ingestion
* CI/CD for dbt
* GitHub Actions
* Data quality monitoring
* Great Expectations
* Advanced Snowflake optimization
* Vector database integration
* AI-powered anomaly detection
* Automated business alerts
* Production deployment of Streamlit applications

---

## ⭐ If You Find This Project Useful

Consider giving the repository a ⭐ and sharing feedback or suggestions for improvements.
