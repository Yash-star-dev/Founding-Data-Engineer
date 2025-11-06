# Multi-Database AI Marketing Personalization Platform

A scalable, production-ready platform for AI-driven marketing personalization, leveraging vector search, graph relationships, and real-time recommendations with a multi-database architecture.

---

## Table of Contents

- [Overview](#overview)
- [Features](#features)
- [Tech Stack](#tech-stack)
- [Project Structure](#project-structure)
- [Setup & Installation](#setup--installation)
- [Configuration](#configuration)
- [Usage](#usage)
- [API Documentation](#api-documentation)
- [Data Pipeline](#data-pipeline)
- [Troubleshooting](#troubleshooting)
- [Contributing](#contributing)

---

## Overview

This platform processes user conversation data, generates semantic embeddings, and provides personalized campaign recommendations through a hybrid retrieval system combining:

- **Vector Search (Milvus):** Find similar users based on conversation embeddings.
- **Graph Relationships (Neo4j):** Map user-campaign engagement patterns.
- **Analytics (SQLite):** Track campaign performance metrics.
- **Document Storage (MongoDB):** Store raw conversation data and metadata.

---

## Features

- Automated ETL pipeline using Apache Airflow.
- Real-time embedding generation with Sentence Transformers.
- FastAPI-based REST API for recommendations.
- Multi-database integration: MongoDB, Milvus, Neo4j, SQLite.
- Centralized logging and error handling.
- Docker Compose orchestration for all services.

---

## Tech Stack

- **Python 3.8+**
- **Apache Airflow 2.9+**
- **FastAPI**
- **Docker Compose**
- **MongoDB**
- **Milvus 2.4.0**
- **Neo4j**
- **SQLite**
- **Sentence Transformers**
- **NumPy**

---

## Project Structure

```
founding_data_eng/
├── dags/
│   └── run_pipeline.py           # Airflow DAG for ETL
├── data/
│   ├── analytics.db              # SQLite database
│   ├── conversations.json        # Sample input data
│   └── embeddings.npy            # Embeddings file
├── src/
│   ├── api/
│   │   └── app.py                # FastAPI recommendation API
│   ├── db/
│   │   └── init_sqlite.py        # SQLite DB initialization
│   ├── pipeline/
│   │   └── generate_data.py      # Data generation logic
│   ├── utils/
│   │   └── logger.py             # Logging setup
│   └── __init__.py
├── docker-compose.yml            # Multi-service orchestration
├── requirements.txt              # Python dependencies
└── README.md                     # Project documentation
```

---

## Setup & Installation

### Prerequisites

- Python 3.8 or higher
- Docker & Docker Compose
- At least 4GB RAM (8GB recommended)

### 1. Clone the Repository

```bash
git clone <your-repo-url>
cd founding_data_eng
```

### 2. Install Python Dependencies (for local dev)

```bash
python -m venv venv
# On Windows:
venv\Scripts\activate
# On Linux/Mac:
source venv/bin/activate

pip install -r requirements.txt
```

### 3. Start All Services with Docker Compose

```bash
docker compose up --build -d
```

This will start MongoDB, Redis, Neo4j, Milvus, Postgres, and all Airflow services.

---

## Configuration

- Environment variables are set in `docker-compose.yml` for all services.
- Data, source code, and DAGs are mounted into containers via Docker volumes.
- Update connection strings in your code if you change service ports or credentials.

---

## Usage

### Airflow ETL Pipeline

- Access Airflow UI at [http://localhost:8080](http://localhost:8080)
- Login with:  
  - Username: `admin`  
  - Password: `admin`
- Enable and trigger the DAG: `founding_data_pipeline`

### FastAPI Recommendation API

- (If running locally)  
  ```bash
  cd src/api
  uvicorn app:app --reload --host 0.0.0.0 --port 8000
  ```
- API available at [http://localhost:8000](http://localhost:8000)
- Interactive docs at [http://localhost:8000/docs](http://localhost:8000/docs)

---

## API Documentation

### GET `/recommendations/{user_id}`

Returns personalized campaign recommendations for a user.

**Example:**
```bash
curl http://localhost:8000/recommendations/user_123
```

**Response:**
```json
{
  "user_id": "user_123",
  "similar_users": ["user_456", "user_789", ...],
  "top_campaigns": [
    {"campaign": "campaign_001", "engagements": 12},
    {"campaign": "campaign_002", "engagements": 8}
  ]
}
```

---

## Data Pipeline

The Airflow DAG (`run_pipeline.py`) performs:

1. **Generate Data:** Synthetic data generation.
2. **Generate Embeddings:** Embedding generation with Sentence Transformers.
3. **MongoDB Ingest:** Store raw conversations.
4. **Milvus Ingest:** Store embeddings for vector search.
5. **Neo4j Ingest:** Store user-campaign relationships.
6. **SQLite Aggregate:** Store campaign engagement metrics.

---

## Troubleshooting

- **DAG not visible in Airflow UI:**  
  - Ensure `run_pipeline.py` is in the `dags/` folder.
  - Check Airflow logs for errors:  
    `docker compose logs airflow-webserver`
  - Ensure enough memory is allocated to Docker/WSL2.

- **Database connection errors:**  
  - Ensure all containers are running:  
    `docker compose ps`
  - Check service logs for details.

- **Out of Memory (OOM) errors:**  
  - Increase WSL2 memory via `.wslconfig` in your user directory.

---

## Contributing

1. Fork the repository
2. Create a feature branch
3. Commit your changes
4. Open a Pull Request

---

## License

MIT License

---

**Built for scalable, AI-driven marketing personalization.**
