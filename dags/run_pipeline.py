import os, time, json
from datetime import datetime, timedelta
import numpy as np
from sentence_transformers import SentenceTransformer
from pymongo import MongoClient
from pymilvus import connections, FieldSchema, CollectionSchema, DataType, Collection
from neo4j import GraphDatabase
import sqlite_utils
import pandas as pd

# Airflow imports
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.dates import days_ago
import sys
sys.path.append("/opt/airflow")

from src.utils.logger import get_logger
from src.pipeline.generate_data import generate

logger = get_logger("pipeline_airflow")

# ---------------- CONFIG ---------------- #
DATA_PATH = "data/conversations.json"
MONGO_URI = os.getenv("MONGO_URI", "mongodb://mongo:27017")
NEO4J_URI = os.getenv("NEO4J_URI", "bolt://neo4j:7687")
NEO4J_USER = os.getenv("NEO4J_USER", "neo4j")
NEO4J_PASS = os.getenv("NEO4J_ PASS", "StrongPass123")
MILVUS_HOST = os.getenv("MILVUS_HOST", "milvus")
MILVUS_PORT = os.getenv("MILVUS_PORT", "19530")
SQLITE_DB = "data/analytics.db"
MODEL_NAME = "all-mpnet-base-v2"

model = SentenceTransformer(MODEL_NAME)
EMB_DIM = model.get_sentence_embedding_dimension()

# ---------------- UTIL FUNCTIONS ---------------- #
def load_json():
    logger.info("Loading JSON data...")
    with open(DATA_PATH) as f:
        rows = json.load(f)
    logger.info(f"Loaded {len(rows)} records.")
    return rows

def ensure_mongo():
    client = MongoClient(MONGO_URI)
    db = client["personalization"]
    col = db["conversations"]
    col.create_index("message_id", unique=True)
    return col

def ensure_milvus(collection_name="embeddings"):
    try:
        connections.connect("default", host=MILVUS_HOST, port=MILVUS_PORT)
        logger.info("Connected to Milvus at %s:%s", MILVUS_HOST, MILVUS_PORT)
        if collection_name in Collection.list():
            col = Collection(collection_name)
        else:
            fields = [
                FieldSchema(name="id", dtype=DataType.INT64, is_primary=True, auto_id=True),
                FieldSchema(name="embedding", dtype=DataType.FLOAT_VECTOR, dim=EMB_DIM),
                FieldSchema(name="message_id", dtype=DataType.VARCHAR, max_length=64),
                FieldSchema(name="user_id", dtype=DataType.VARCHAR, max_length=64)
            ]
            schema = CollectionSchema(fields, description="embeddings")
            col = Collection(collection_name, schema=schema)
        return col
    except Exception as e:
        logger.warning(f"Milvus unavailable: {e}. Using FAISS fallback.")
        return None

def ensure_neo4j():
    return GraphDatabase.driver(NEO4J_URI, auth=(NEO4J_USER, NEO4J_PASS))

def connect_sqlite():
    db = sqlite_utils.Database(SQLITE_DB)
    if "engagements" not in db.table_names():
        db["engagements"].create({"user_id": str, "campaign": str, "engagements": int})
    return db

# ---------------- AIRFLOW TASKS ---------------- #

def generate_embeddings(**context):
    rows = load_json()
    texts = [r["message"] for r in rows]
    emb = model.encode(texts, show_progress_bar=False, convert_to_numpy=True)
    np.save("data/embeddings.npy", emb)
    context["ti"].xcom_push(key="rows", value=rows)
    logger.info("Embeddings generated and saved.")
    return True

def mongo_ingest(**context):
    rows = context["ti"].xcom_pull(key="rows", task_ids="generate_embeddings")
    col = ensure_mongo()
    inserted = 0
    for r in rows:
        try:
            col.insert_one(r)
            inserted += 1
        except Exception:
            pass
    logger.info(f"Inserted {inserted} records into Mongo.")
    return True

def milvus_ingest(**context):
    rows = context["ti"].xcom_pull(key="rows", task_ids="generate_embeddings")
    emb = np.load("data/embeddings.npy")
    col = ensure_milvus()
    if col:
        vectors = emb.tolist()
        message_ids = [r["message_id"] for r in rows]
        user_ids = [r["user_id"] for r in rows]
        col.insert([vectors, message_ids, user_ids])
        col.flush()
        logger.info("Inserted embeddings into Milvus.")
    else:
        np.save("data/embeddings_fallback.npy", emb)
    return True

def neo4j_ingest(**context):
    rows = context["ti"].xcom_pull(key="rows", task_ids="generate_embeddings")
    driver = ensure_neo4j()
    with driver.session() as s:
        s.run("CREATE CONSTRAINT user_unique IF NOT EXISTS FOR (u:User) REQUIRE u.user_id IS UNIQUE")
        s.run("CREATE CONSTRAINT campaign_unique IF NOT EXISTS FOR (c:Campaign) REQUIRE c.campaign_id IS UNIQUE")
        for r in rows:
            s.run("""
                MERGE (u:User {user_id: $user})
                MERGE (c:Campaign {campaign_id: $campaign})
                MERGE (u)-[:INTERACTED_WITH {message_id:$mid, intent:$intent}]->(c)
            """, {"user": r["user_id"], "campaign": r["campaign"], "mid": r["message_id"], "intent": r.get("intent")})
    logger.info("Neo4j relationships populated.")
    return True

def sqlite_aggregate(**context):
    rows = context["ti"].xcom_pull(key="rows", task_ids="generate_embeddings")
    df = pd.DataFrame(rows)
    agg = df.groupby(["user_id", "campaign"]).agg({"engaged": "sum"}).reset_index().rename(columns={"engaged": "engagements"})
    db = connect_sqlite()
    tbl = db["engagements"]
    for rec in agg.to_dict(orient="records"):
        tbl.insert(rec, pk=None, replace=True)
    logger.info("Aggregated data saved to SQLite.")
    return True

def generate_data_task(**context):
    from pipeline.generate_data import generate
    generate(1000)


# ---------------- DAG DEFINITION ---------------- #

default_args = {
    "owner": "data_team",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=3),
}

with DAG(
    "founding_data_pipeline",
    default_args=default_args,
    description="End-to-end embedding + ingestion pipeline",
    schedule_interval=None,
    start_date=days_ago(1),
    catchup=False,
    tags=["etl", "airflow", "milvus", "neo4j"],
) as dag:
    generate_data_op = PythonOperator(
        task_id="generate_data",
        python_callable=generate_data_task,
        provide_context=True,
    )

    generate_embeddings_task = PythonOperator(
        task_id="generate_embeddings",
        python_callable=generate_embeddings,
        provide_context=True,
    )

    mongo_task = PythonOperator(
        task_id="mongo_ingest",
        python_callable=mongo_ingest,
        provide_context=True,
    )

    milvus_task = PythonOperator(
        task_id="milvus_ingest",
        python_callable=milvus_ingest,
        provide_context=True,
    )

    neo4j_task = PythonOperator(
        task_id="neo4j_ingest",
        python_callable=neo4j_ingest,
        provide_context=True,
    )

    sqlite_task = PythonOperator(
        task_id="sqlite_aggregate",
        python_callable=sqlite_aggregate,
        provide_context=True,
    )

    generate_data_op >> generate_embeddings_task >> [mongo_task, milvus_task] >> neo4j_task >> sqlite_task
