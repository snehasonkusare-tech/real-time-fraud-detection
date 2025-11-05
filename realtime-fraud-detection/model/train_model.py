import os
import joblib
import numpy as np
import pandas as pd
from sklearn.ensemble import IsolationForest
from sklearn.model_selection import train_test_split

os.makedirs("model", exist_ok=True)

def synthesize(n=20000, seed=7):
    rng = np.random.default_rng(seed)
    base = pd.DataFrame({
        "amount": rng.gamma(2.0, 50.0, size=n),
        "distance_from_home": rng.gamma(3.0, 2.0, size=n),
        "is_international": rng.integers(0, 2, size=n),
        "device_trust": rng.uniform(0.3, 1.0, size=n),
        "velocity_1h": rng.gamma(2.0, 1.5, size=n),
        "merchant_risk": rng.uniform(0.0, 1.0, size=n),
    })
    # inject anomalies
    idx = rng.choice(n, size=int(0.02*n), replace=False)
    base.loc[idx, "amount"] *= rng.uniform(8, 15, size=len(idx))
    base.loc[idx, "distance_from_home"] *= rng.uniform(5, 10, size=len(idx))
    base.loc[idx, "device_trust"] = rng.uniform(0.0, 0.3, size=len(idx))
    base["label"] = 0
    base.loc[idx, "label"] = 1
    return base

def train_isolation_forest(df, features):
    X = df[features].values
    model = IsolationForest(
        n_estimators=200,
        contamination=0.02,
        random_state=42,
        n_jobs=-1
    )
    model.fit(X)
    return model

if __name__ == "__main__":
    df = synthesize()
    features = ["amount","distance_from_home","is_international","device_trust","velocity_1h","merchant_risk"]
    model = train_isolation_forest(df, features)
    joblib.dump({"model": model, "features": features}, "model/model_iforest.pkl")
    print("Saved model/model_iforest.pkl")
