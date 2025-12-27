from __future__ import annotations

import json
import logging
import time   
from datetime import datetime, date 

import requests
from airflow.decorators import dag, task
from airflow.exceptions import AirflowException
from airflow.providers.google.cloud.hooks.bigquery import BigQueryHook
from airflow.providers.google.cloud.hooks.gcs import GCSHook

from include.dbt.cosmos_config import DBT_PROJECT_CONFIG, DBT_CONFIG
from cosmos.airflow.task_group import DbtTaskGroup
from cosmos.constants import LoadMode
from cosmos.config import RenderConfig

logger = logging.getLogger(__name__)

GCP_CONN_ID = "google_cloud_default"
GCS_CONN_ID = "google_cloud_default"

BUCKET_NAME = "bucket_jet100"
BQ_PROJECT_ID = "jet100-482301"
BQ_DATASET_ID = "xkcd"

# RAW table for ingestion; dbt incremental `stg_xkcd_comics` will handle dedup + schema
BQ_RAW_TABLE_ID = "xkcd_raw"  # full name: jet100-482301.xkcd.xkcd_raw


@dag(
    dag_id="xkcd_to_gcs_to_bq_and_dbt",
    start_date=datetime(2025, 1, 1),
    # Run every Monday, Wednesday, Friday at 06:00
    schedule="0 6 * * 1,3,5",
    catchup=False,
    tags=["xkcd", "gcs", "bigquery", "dbt", "cosmos"],
)

def xkcd_to_gcs_to_bq_and_dbt():
    @task
    def extract_xkcd(
        max_wait_minutes: int = 120,
        poll_interval_seconds: int = 300,
    ) -> dict:
        """
        Poll the XKCD API until today's comic is available (or timeout),
        then validate essential fields and save to local NDJSON.
        """
        url = "https://xkcd.com/info.0.json"
        required_keys = ["num", "title", "year", "month", "day"]
        deadline_ts = datetime.utcnow().timestamp() + max_wait_minutes * 60

        while True:
            logger.info("Requesting XKCD data from %s", url)
            try:
                r = requests.get(url, timeout=30)
                r.raise_for_status()
            except requests.exceptions.Timeout as exc:
                logger.error("Timeout calling XKCD API: %s", exc)
                raise AirflowException("Timeout calling XKCD API") from exc
            except requests.exceptions.RequestException as exc:
                logger.error("Request error calling XKCD API: %s", exc)
                raise AirflowException(f"Error calling XKCD API: {exc}") from exc

            try:
                data = r.json()
            except ValueError as exc:
                logger.error("Invalid JSON from XKCD API: %s", exc)
                raise AirflowException("Invalid JSON from XKCD API") from exc

            # Basic schema validation
            missing = [k for k in required_keys if k not in data]
            if missing:
                raise AirflowException(f"Missing keys in XKCD response: {missing}")

            # Check if this is today's comic
            try:
                pub_date = date(
                    int(data["year"]),
                    int(data["month"]),
                    int(data["day"]),
                )
            except ValueError as exc:
                logger.error("Invalid date fields in XKCD response: %s", exc)
                raise AirflowException("Invalid date fields in XKCD response") from exc

            #pub_date = date(int(data["year"]), int(data["month"]), int(data["day"]))
            #today = pub_date

            today = datetime.utcnow().date()

            if pub_date >= today:
                logger.info(
                    "Today's XKCD comic #%s is available with date %s",
                    data["num"],
                    pub_date,
                )
                break

            now_ts = datetime.utcnow().timestamp()
            if now_ts >= deadline_ts:
                raise AirflowException(
                    f"Comic for today ({today}) not available after "
                    f"waiting {max_wait_minutes} minutes."
                )

            logger.info(
                "Comic for today (%s) not yet available (latest is %s). "
                "Sleeping %s seconds before polling again.",
                today,
                pub_date,
                poll_interval_seconds,
            )
            time.sleep(poll_interval_seconds)

        # Normalize date parts to string for consistent BQ schema
        data["year"] = str(data.get("year", ""))
        data["month"] = str(data.get("month", ""))
        data["day"] = str(data.get("day", ""))

        comic_num = data["num"]
        local_path = f"/tmp/xkcd_{comic_num}.ndjson"

        try:
            with open(local_path, "w", encoding="utf-8") as f:
                f.write(json.dumps(data, ensure_ascii=False) + "\n")
        except OSError as exc:
            logger.error("Failed to write local file %s: %s", local_path, exc)
            raise AirflowException(f"Failed to write local file {local_path}") from exc

        logger.info("Saved XKCD #%s to %s", comic_num, local_path)

        return {
            "comic_num": comic_num,
            "local_path": local_path,
            "object_name": f"xkcd/xkcd_{comic_num}.ndjson",
        }


    @task
    def upload_to_gcs(payload: dict) -> dict:
        """
        Upload the NDJSON file to GCS and return the payload with gcs_uri added.
        """
        hook = GCSHook(gcp_conn_id=GCS_CONN_ID)

        try:
            hook.upload(
                bucket_name=BUCKET_NAME,
                object_name=payload["object_name"],
                filename=payload["local_path"],
                mime_type="application/x-ndjson",
            )
        except Exception as exc:
            logger.error(
                "Failed to upload %s to bucket %s: %s",
                payload["local_path"],
                BUCKET_NAME,
                exc,
            )
            raise AirflowException("Failed to upload file to GCS") from exc

        payload["gcs_uri"] = f"gs://{BUCKET_NAME}/{payload['object_name']}"
        logger.info("Uploaded to %s", payload["gcs_uri"])
        return payload

    @task
    def load_to_bigquery(payload: dict) -> str:
        """
        Load from GCS into a RAW BigQuery table (append).
        Dedup + schema consistency are handled later by dbt incremental model
        `stg_xkcd_comics`.
        """
        destination = f"{BQ_PROJECT_ID}.{BQ_DATASET_ID}.{BQ_RAW_TABLE_ID}"

        bq = BigQueryHook(gcp_conn_id=GCP_CONN_ID)

        configuration = {
            "load": {
                "sourceUris": [payload["gcs_uri"]],
                "destinationTable": {
                    "projectId": BQ_PROJECT_ID,
                    "datasetId": BQ_DATASET_ID,
                    "tableId": BQ_RAW_TABLE_ID,
                },
                "sourceFormat": "NEWLINE_DELIMITED_JSON",
                "writeDisposition": "WRITE_APPEND",
                "ignoreUnknownValues": True,
                "schema": {
                    "fields": [
                        {"name": "num", "type": "INTEGER"},
                        {"name": "title", "type": "STRING"},
                        {"name": "safe_title", "type": "STRING"},
                        {"name": "year", "type": "STRING"},
                        {"name": "month", "type": "STRING"},
                        {"name": "day", "type": "STRING"},
                        {"name": "alt", "type": "STRING"},
                        {"name": "img", "type": "STRING"},
                        {"name": "transcript", "type": "STRING"},
                        {"name": "link", "type": "STRING"},
                        {"name": "news", "type": "STRING"},
                    ]
                },
            }
        }

        try:
            job = bq.insert_job(configuration=configuration)
            # wait for completion so the next dbt step doesn't start too early
            job.result()
        except Exception as exc:
            logger.error("Failed to submit BigQuery load job: %s", exc)
            raise AirflowException("Failed to submit BigQuery load job") from exc

        logger.info("BigQuery load job submitted: %s", job.job_id)

        msg = f"Loaded {payload['gcs_uri']} into {destination}"
        logger.info(msg)
        return msg

    # Cosmos dbt task group (runs models/transform)
    transform = DbtTaskGroup(
        group_id="transform",
        project_config=DBT_PROJECT_CONFIG,
        profile_config=DBT_CONFIG,
        render_config=RenderConfig(
            load_method=LoadMode.DBT_LS,
            select=["path:models/transform"],
        ),
    )

    p = extract_xkcd()
    p = upload_to_gcs(p)
    load_done = load_to_bigquery(p)

    # run dbt after load
    load_done >> transform


dag = xkcd_to_gcs_to_bq_and_dbt()