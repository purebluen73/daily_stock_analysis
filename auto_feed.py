import imaplib
from concept_db import update_concepts
import email
import json
import os
import re
from openai import OpenAI
import akshare as ak

CFG = {}
if os.path.exists("config.toml"):
    with open("config.toml", encoding='utf-8') as f:
        for line in f:
            if "=" in line: k,v = line.split("=",1); CFG[k.strip()] = v.strip().replace('"','').replace("'","")

client = OpenAI(
    base_url=CFG.get("LLM_BASE_URL"), 
    api_key=CFG.get("LLM_API_KEY")
)

def get_whitelist():
    try:
        print("🛡️ 获取全市场代码白名单...")
        df = ak.stock_zh_a_spot_em()
        return set(df['代码'].tolist())
    except: return None

def extract_intel(text):
    """
    智能提取：识别股票代码、热门概念，以及【核心作战方针】
    """
    prompt = f"""
    任务：分析以下邮件，提取关键交易情报。
    
    【核心指令】：
    1. **识别股票+归类概念**：找出邮件中提到的所有 A 股股票，并标注每只股票所属的概念/板块。
    2. **中文转码 (Translate Names)**：如果只出现了中文名称（如“茅台”、“通富微电”），必须将其转换为 **6位数字代码**。
    3. **提取热点**：提取邮件中明确提到的“热门概念/板块”。
    4. **作战方针 (关键新增)**：请总结邮件中关于大盘情绪、资金风格及操作节奏的核心观点（限50字内）。例如：“量化主导砸盘，严禁追高，只做恐慌低吸”或“情绪回暖，适合接力”。
    
    邮件内容摘要：
    {text[:8000]}...
    
    输出必须是纯 JSON 格式：
    {{
      "codes": ["600519", "002156"],
      "concepts": ["白酒", "半导体"],
      "stock_concepts": {{"600519": "白酒", "002156": "半导体"}},
      "market_sentiment": "这里填入作战方针..."
    }}
    """
    try:
        resp = client.chat.completions.create(
            model=CFG.get("LLM_MODEL"),
            messages=[{"role": "user", "content": prompt}],
            temperature=0.0,
            max_tokens=8192
        )
        content = resp.choices[0].message.content
        
        # === Regex JSON 强力提取 ===
        match = re.search(r'```json\s*(\{.*?\})\s*```', content, re.DOTALL)
        if match: return json.loads(match.group(1))
        
        match = re.search(r'(\{.*\})', content, re.DOTALL)
        if match: return json.loads(match.group(1))
            
        return json.loads(content)
        
    except Exception as e:
        print(f"提取失败: {e}")
        return {"codes": [], "concepts": [], "market_sentiment": "无明确方针"}

def main():
    try:
        print("📧 扫描 Gmail...")
        mail = imaplib.IMAP4_SSL("imap.gmail.com")
        mail.login(CFG["GMAIL_USER"], CFG["GMAIL_PASS"])
        mail.select("INBOX")
        
        _, msgs = mail.search(None, 'ALL')
        if not msgs[0]: print("📭 空箱"); return
        
        # 锁定最新一封
        latest_id = msgs[0].split()[-1]
        print(f"🔍 读取最新邮件 ID: {latest_id.decode()}")
        
        _, data = mail.fetch(latest_id, "(RFC822)")
        msg = email.message_from_bytes(data[0][1])
        
        content = ""
        if msg.is_multipart():
            for part in msg.walk():
                if part.get_content_type() == "text/plain":
                    content = part.get_payload(decode=True).decode('utf-8','ignore')
                    break
        else:
            content = msg.get_payload(decode=True).decode('utf-8','ignore')
            
        if not content: return

        intel = extract_intel(content)
        raw_codes = set(intel.get("codes", []))
        stock_concepts = intel.get("stock_concepts", {})
        hot_concepts = intel.get("concepts", [])
        sentiment = intel.get("market_sentiment", "无")
        
        print(f"🤖 AI 发现: {len(raw_codes)} 只股票 | 方针: {sentiment}")
        
        # 白名单校验
        whitelist = get_whitelist()
        final_codes = []
        if whitelist:
            for c in raw_codes:
                if c in whitelist: final_codes.append(c)
        else:
            final_codes = list(raw_codes)
            
        data_to_save = {
            "codes": final_codes,
            "mail_concepts": hot_concepts,
            "market_sentiment": sentiment,
            "stock_concepts": {c: stock_concepts.get(c, "") for c in final_codes if c in stock_concepts}
        }

        # 默认为临时邮件分析文件，Bot 会读取此文件
        with open("email_stocks.json", "w") as f:
            json.dump(data_to_save, f)
        print(f"✅ 锁定 {len(final_codes)} 只股票, 写入 email_stocks.json")
        update_concepts(stock_concepts)  # 累积到概念库
        
    except Exception as e:
        print(f"❌ 流程异常: {e}")

if __name__ == "__main__":
    main()
