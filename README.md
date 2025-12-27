Overview
========

This project is an end-to-end data pipeline for XKCD comics.  
It:

- Fetches the latest XKCD comic from the public API  
- Stores raw JSON in **Google Cloud Storage (GCS)** and **BigQuery**  
- Builds a simple **star schema** using **dbt**  
- Runs **dbt tests** in Airflow to check data quality  

Prerequisites
================

You need:

- A **GCP project**
- One **BigQuery dataset**, for example: `xkcd`
- One **GCS bucket**, for example: `bucket_jet100`
- A **service account** with:
  - Read/write access to the GCS bucket
  - Read/write access to the BigQuery dataset
- A local **Airflow** setup, for example:
  - **Astronomer CLI**
  - **Docker** installed and running

In the Airflow UI, create a connection:

- **Conn Id:** `google_cloud_default`
- **Conn Type:** `Google Cloud`
- **Auth:** Use your GCP service account
  - Either via key file
  - Or Application Default Credentials

Configuration
================

Update these values in `dags/xkcd.py` to match your environment:

```python

BUCKET_NAME = "bucket_jet100"      # your GCS bucket
BQ_PROJECT_ID = "your-project-id"  # your GCP project id
BQ_DATASET_ID = "xkcd"             # your BigQuery dataset
BQ_RAW_TABLE_ID = "xkcd_raw"       # raw table name
```

Install Dependencies
=====================

In `requirements.txt`:

```txt
requests
astronomer-cosmos==1.0.3

dbt-core==1.7.9
dbt-bigquery==1.7.9
```

Local Credentials Setup
========================

To let Airflow authenticate to GCP:

1. **Add your service account key**

   - Save your GCP service account key file as:  
     `include/gcp/service_account.json`

2. **Create your `.env` file**

   - Duplicate the example file:
     - `cp .env.example .env`
   - Open `.env` and update the variable:

   ```env
   AIRFLOW_CONN_GOOGLE_CLOUD_DEFAULT=your-google-cloud-connection-string

Then, from the project root, start the Airflow environment:

```txt
astro dev start
```

