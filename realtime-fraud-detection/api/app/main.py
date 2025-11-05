from fastapi import FastAPI
from pydantic import BaseModel, Field
import joblib, os
import numpy as np

MODEL_PATH = os.getenv("MODEL_PATH", "model/model_iforest.pkl")
obj = joblib.load(MODEL_PATH)
model = obj["model"]
features = obj["features"]

app = FastAPI(title="Fraud Scoring API")

class Txn(BaseModel):
    amount: float = Field(..., ge=0)
    distance_from_home: float = Field(..., ge=0)
    is_international: int = Field(..., ge=0, le=1)
    device_trust: float = Field(..., ge=0, le=1)
    velocity_1h: float = Field(..., ge=0)
    merchant_risk: float = Field(..., ge=0, le=1)

@app.get("/health")
def health():
    return {"status": "ok", "features": features}

@app.post("/score")
def score(t: Txn):
    x = np.array([[t.amount, t.distance_from_home, t.is_international, t.device_trust, t.velocity_1h, t.merchant_risk]])
    score = float(-model.score_samples(x)[0])
    return {"anomaly_score": score, "is_anomaly": score > 0.75}
