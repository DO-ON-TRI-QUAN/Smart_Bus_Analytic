import pandas as pd
df = pd.read_csv("output/corridor_stats.csv", dtype={"corridor": str})
w = df[df["window_start"].between("2019-11-26 15:05:00", "2019-11-26 15:25:00")]
cols = ["window_start", "corridor", "readings", "invalid_readings", "active_buses", "avg_speed", "slow_readings"]
print(w[w["corridor"].isin(["1", "4", "5", "6", "9"])].sort_values(["corridor", "window_start"])[cols].to_string())