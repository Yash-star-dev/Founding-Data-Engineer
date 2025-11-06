# src/api/app.py
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
import numpy as np
from sentence_transformers import SentenceTransformer
from pymilvus import connections, Collection
from neo4j import GraphDatabase
import sqlite_utils
import os
from utils.logger import get_logger

logger = get_logger("api")

app = FastAPI()
MODEL_NAME = "all-mpnet-base-v2"
model = SentenceTransformer(MODEL_NAME)
EMB_DIM = model.get_sentence_embedding_dimension()

# configs (same as pipeline)
MILVUS_HOST = os.getenv("MILVUS_HOST","127.0.0.1")
MILVUS_PORT = os.getenv("MILVUS_PORT","19530")
NEO4J_URI = os.getenv("NEO4J_URI","bolt://localhost:7687")
NEO4J_USER = os.getenv("NEO4J_USER","neo4j")
NEO4J_PASS = os.getenv("NEO4J_PASS","StrongPass123")
SQLITE = "data/analytics.db"

# connect DBs
try:
    connections.connect("default", host=MILVUS_HOST, port=MILVUS_PORT)
    milvus_col = Collection("embeddings")
    logger.info("Connected to Milvus collection embeddings")
except Exception as e:
    logger.warning("Milvus not available for API: %s", e)
    milvus_col = None

neo_driver = GraphDatabase.driver(NEO4J_URI, auth=(NEO4J_USER, NEO4J_PASS))
sqlite_db = sqlite_utils.Database(SQLITE)

@app.get("/recommendations/{user_id}")
def recommendations(user_id: str):
    # 1) get a synthetic user embedding (for demo we'll fetch latest message of user from Mongo, or simulate)
    # to keep API self-contained, we accept the latest message text as param? Here we'll simulate by encoding user_id.
    user_text = f"user_profile_{user_id}"
    user_emb = model.encode([user_text])[0].astype(np.float32)

    # 2) vector search top K -> get message_ids and map to user_ids
    top_k = 10
    similar_users = []
    if milvus_col:
        search_res = milvus_col.search([user_emb.tolist()], "embedding", param={"metric_type":"L2"}, limit=top_k)
        # collect user ids
        for r in search_res[0]:
            user = r.entity.get("user_id")
            if user and user not in similar_users:
                similar_users.append(user)
    else:
        raise HTTPException(status_code=503, detail="Milvus not connected; FAISS fallback not implemented in API")

    # 3) for each similar user, query Neo4j for campaigns
    campaigns = {}
    with neo_driver.session() as s:
        for su in similar_users[:top_k]:
            # find campaigns connected to this user
            res = s.run("""
            MATCH (u:User {user_id:$uid})-[:INTERACTED_WITH]->(c:Campaign)
            RETURN c.campaign_id as campaign, count(*) as cnt
            """, {"uid": su})
            for r in res:
                c = r["campaign"]
                campaigns.setdefault(c, 0)
                campaigns[c] += r["cnt"]

    # 4) rank campaigns by engagements from analytics sqlite (join)
    ranked = []
    for c, score in campaigns.items():
        rows = list(sqlite_db["engagements"].rows_where("campaign = ?", [c]))
        total_engagements = sum([row["engagements"] for row in rows]) if rows else 0
        ranked.append((c, total_engagements))
    ranked.sort(key=lambda x: x[1], reverse=True)
    top5 = [{"campaign": c, "engagements": e} for c,e in ranked[:5]]
    return {"user_id": user_id, "similar_users": similar_users[:5], "top_campaigns": top5}
