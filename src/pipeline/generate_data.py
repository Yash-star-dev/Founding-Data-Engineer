# src/pipeline/generate_data.py
import json, random, uuid
from datetime import datetime, timedelta
from pathlib import Path

USERS = [f"user_{i}" for i in range(1,51)]
CAMPAIGNS = [f"campaign_{i}" for i in range(1,11)]
INTENTS = ["promo", "support", "onboarding", "feedback"]

def gen_message(u):
    ts = datetime.utcnow() - timedelta(days=random.randint(0,365), hours=random.randint(0,23))
    return {
        "user_id": u,
        "message_id": str(uuid.uuid4()),
        "message": random.choice([
            "I need help with my order",
            "Tell me about the new offer",
            "How do I reset?",
            "I love product X",
            "Unsubscribe me"
        ]),
        "timestamp": ts.isoformat(),
        "campaign": random.choice(CAMPAIGNS),
        "intent": random.choice(INTENTS),
        "engaged": random.choice([0,1])
    }

def generate(n=500):
    Path("data").mkdir(exist_ok=True)
    out = []
    for _ in range(n):
        u = random.choice(USERS)
        out.append(gen_message(u))
    with open("data/conversations.json","w") as f:
        json.dump(out,f,indent=2)
    print("Wrote data/conversations.json with", len(out), "rows")

if __name__ == "__main__":
    generate(1000)
