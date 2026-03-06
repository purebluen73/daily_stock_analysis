from typing import Dict, Any


def apply_risk_policy(wyckoff: Dict[str, Any], quant_data: Dict[str, Any], cfg: Dict[str, str]) -> Dict[str, Any]:
    out = dict(wyckoff)
    decision = str(out.get("final_decision", "WAIT")).upper()

    # black swan hard stop
    if str(cfg.get("RISK_BLACK_SWAN_SWITCH", "off")).lower() == "on":
        if decision in {"BUY", "HOLD"}:
            out["final_decision"] = "WAIT"
            out["reason"] = f"[RISK] black swan switch on | {out.get('reason', '')}"
            out["trade_style"] = "🛑风险熔断"
        return out

    # conservative mode: non-demon stock no aggressive buy
    if str(cfg.get("RISK_MODE", "normal")).lower() == "conservative":
        is_demon = bool(quant_data.get("is_demon", False))
        if not is_demon and decision == "BUY":
            out["final_decision"] = "WAIT"
            out["reason"] = f"[RISK] conservative mode non-demon downgrade | {out.get('reason', '')}"
            out["trade_style"] = "🛡️保守模式"

    return out
