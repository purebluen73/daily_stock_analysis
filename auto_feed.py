import imaplib
import email
import json
import os
import re
from datetime import datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

import akshare as ak
from core.data_provider import get_provider
from openai import OpenAI

from concept_db import update_concepts
from core.config_loader import load_runtime_config
from core.llm_runtime import extract_chat_message_text, llm_completion_options

CFG = load_runtime_config()

client = OpenAI(
    base_url=CFG.get("LLM_BASE_URL"),
    api_key=CFG.get("LLM_API_KEY"),
)

BASE_DIR = Path(__file__).resolve().parent
DATA_DIR = BASE_DIR / "data"
EMAIL_STOCKS_PATH = BASE_DIR / "email_stocks.json"
EMAIL_HISTORY_PATH = DATA_DIR / "email_history.json"
SGT = ZoneInfo("Asia/Singapore")
MAX_HISTORY_DAYS = int(os.getenv("EMAIL_HISTORY_DAYS", "7"))



def _normalize_code(code: str) -> str:
    """Normalize a pure 6-digit stock code to sh/sz/bj prefixed form for whitelist matching.

    Only processes pure 6-digit strings (non-6-digit input is rejected upstream by _is_valid_6digit).
    Prefix rules (aligned with Sina data source):
      920xxx         -> bj  (Beijing Stock Exchange)
      4xxxxx / 8xxxxx -> bj (Beijing Stock Exchange)
      6xxxxx / 9xxxxx -> sh (Shanghai)
      others         -> sz  (Shenzhen)
    """
    s = str(code).strip()
    if len(s) != 6 or not s.isdigit():
        return s
    if s[0] in ('4', '8') or s.startswith('920'):
        return 'bj' + s
    if s[0] in ('6', '9'):
        return 'sh' + s
    return 'sz' + s


def _is_valid_6digit(code: str) -> bool:
    """Return True only if code is a pure 6-digit string."""
    s = str(code).strip()
    return len(s) == 6 and s.isdigit()


def get_whitelist():
    try:
        print("🛡️ 获取全市场代码白名单...")
        _dp = get_provider()
        _r = _dp.get_spot_snapshot()
        if _r.ok and _r.data is not None:
            df = _r.data
        else:
            df = ak.stock_zh_a_spot_em()  # original fallback
        return set(df["代码"].tolist())
    except Exception:
        return None


def extract_intel(text):
    """
    智能提取：识别股票代码、热门概念，以及核心作战方针。
    """
    prompt = f"""
    任务：分析以下邮件，提取关键交易情报。

    【核心指令】：
    1. 识别股票+归类概念：找出邮件中提到的所有 A 股股票，并标注每只股票所属概念/板块。
    2. 中文转码：如果只出现中文名称，必须转换为 6 位数字代码。
    3. 提取热点：提取邮件中明确提到的热门概念/板块。
    4. 作战方针：总结大盘情绪、资金风格和操作节奏（限 50 字内）。

    邮件内容摘要：
    {text[:8000]}...

    输出必须是纯 JSON：
    {{
      "codes": ["600519", "002156"],
      "concepts": ["白酒", "半导体"],
      "stock_concepts": {{"600519": "白酒", "002156": "半导体"}},
      "market_sentiment": "这里填入作战方针"
    }}
    """

    try:
        resp = client.chat.completions.create(
            model=CFG.get("LLM_MODEL"),
            messages=[{"role": "user", "content": prompt}],
            temperature=0.0,
            **llm_completion_options(
                CFG,
                "STOCK_ANALYSIS_MAX_COMPLETION_TOKENS",
                16000,
                effort_key="STOCK_ANALYSIS_LLM_REASONING_EFFORT",
            ),
        )
        content = extract_chat_message_text(resp)

        match = re.search(r"```json\s*(\{.*?\})\s*```", content, re.DOTALL)
        if match:
            return json.loads(match.group(1))

        match = re.search(r"(\{.*\})", content, re.DOTALL)
        if match:
            return json.loads(match.group(1))

        return json.loads(content)
    except Exception as e:
        print(f"提取失败: {e}")
        return {
            "codes": [],
            "concepts": [],
            "market_sentiment": "无明确方针",
            "stock_concepts": {},
        }


def _append_email_history(codes, concepts, stock_concepts, sentiment):
    """
    写入 data/email_history.json（最近 MAX_HISTORY_DAYS 天）。
    - 同日覆盖
    - 新记录在前
    - 不增加额外 LLM 调用
    """
    now_sgt = datetime.now(SGT)
    today_str = now_sgt.strftime("%Y-%m-%d")

    entry = {
        "date": today_str,
        "codes": [str(c).strip() for c in codes if str(c).strip()],
        "concepts": concepts if isinstance(concepts, list) else [],
        "stock_concepts": stock_concepts if isinstance(stock_concepts, dict) else {},
        "market_sentiment": str(sentiment or "").strip(),
        "recorded_at": now_sgt.strftime("%Y-%m-%d %H:%M:%S"),
    }

    history = []
    if EMAIL_HISTORY_PATH.exists():
        try:
            loaded = json.loads(EMAIL_HISTORY_PATH.read_text(encoding="utf-8"))
            if isinstance(loaded, list):
                history = loaded
        except Exception:
            history = []

    history = [h for h in history if isinstance(h, dict) and h.get("date") != today_str]
    history.insert(0, entry)

    cutoff = (now_sgt - timedelta(days=MAX_HISTORY_DAYS)).strftime("%Y-%m-%d")
    history = [h for h in history if isinstance(h, dict) and str(h.get("date", "")) >= cutoff]

    DATA_DIR.mkdir(parents=True, exist_ok=True)
    tmp_path = EMAIL_HISTORY_PATH.with_suffix(".json.tmp")
    tmp_path.write_text(json.dumps(history, ensure_ascii=False, indent=2), encoding="utf-8")
    os.replace(tmp_path, EMAIL_HISTORY_PATH)
    print(f"📚 Email history updated: retained={len(history)}")


def main():
    try:
        print("📧 扫描 Gmail...")
        mail = imaplib.IMAP4_SSL("imap.gmail.com")
        mail.login(CFG["GMAIL_USER"], CFG["GMAIL_PASS"])
        mail.select("INBOX")

        _, msgs = mail.search(None, "ALL")
        if not msgs[0]:
            print("📭 空箱")
            return

        latest_id = msgs[0].split()[-1]
        print(f"🔍 读取最新邮件 ID: {latest_id.decode()}")

        _, data = mail.fetch(latest_id, "(RFC822)")
        msg = email.message_from_bytes(data[0][1])

        content = ""
        if msg.is_multipart():
            for part in msg.walk():
                if part.get_content_type() == "text/plain":
                    content = part.get_payload(decode=True).decode("utf-8", "ignore")
                    break
        else:
            content = msg.get_payload(decode=True).decode("utf-8", "ignore")

        if not content:
            return

        intel = extract_intel(content)
        raw_codes = set(intel.get("codes", []))
        stock_concepts = intel.get("stock_concepts", {})
        hot_concepts = intel.get("concepts", [])
        sentiment = intel.get("market_sentiment", "无")

        print(f"🤖 AI 发现: {len(raw_codes)} 只股票 | 方针: {sentiment}")

        whitelist = get_whitelist()
        final_codes = []
        if whitelist:
            for c in raw_codes:
                if not _is_valid_6digit(c):
                    print(f"⚠️ 跳过非标准代码: {c!r}")
                    continue
                if _normalize_code(c) in whitelist:
                    final_codes.append(c)
            if raw_codes and not final_codes:
                sample_raw = list(raw_codes)[:3]
                sample_wl = list(whitelist)[:3]
                print(f"⚠️ WARNING: {len(raw_codes)} raw codes all filtered out. "
                      f"raw_sample={sample_raw}, whitelist_sample={sample_wl}")
        else:
            final_codes = [c for c in raw_codes if _is_valid_6digit(c)]

        data_to_save = {
            "codes": final_codes,
            "mail_concepts": hot_concepts,
            "market_sentiment": sentiment,
            "stock_concepts": {
                c: stock_concepts.get(c, "")
                for c in final_codes
                if c in stock_concepts
            },
        }

        EMAIL_STOCKS_PATH.write_text(
            json.dumps(data_to_save, ensure_ascii=False, indent=2),
            encoding="utf-8",
        )
        print(f"✅ 锁定 {len(final_codes)} 只股票, 写入 {EMAIL_STOCKS_PATH}")

        update_concepts(stock_concepts)
        _append_email_history(final_codes, hot_concepts, stock_concepts, sentiment)

    except Exception as e:
        print(f"❌ 流程异常: {e}")


if __name__ == "__main__":
    main()
