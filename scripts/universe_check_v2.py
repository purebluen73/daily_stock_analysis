import logging
from quant_herd_backtest_sina_hybrid import fetch_universe

logging.basicConfig(level=logging.INFO)
logging.getLogger("httpx").setLevel(logging.WARNING)
u = fetch_universe()
print(f"Universe size: {len(u)}")
codes = {m.code for m in u}
for target in ["300058", "300017", "600410", "601868", "601669"]:
    status = "FOUND" if target in codes else "MISSING"
    print(f"{target}: {status}")
