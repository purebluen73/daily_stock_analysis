#!/usr/bin/env python3
"""
批量邮件分析脚本 - 建立概念标签数据库
分析最近 N 封邮件，提取每封邮件的 stock_concepts，累积到 concept_db.json
"""
import imaplib
import email
import json
import os
import re
from openai import OpenAI
from concept_db import update_concepts, load_concept_db
from core.config_loader import load_runtime_config
from core.llm_runtime import extract_chat_message_text, llm_completion_options

CFG = load_runtime_config()

client = OpenAI(
    base_url=CFG.get("LLM_BASE_URL"),
    api_key=CFG.get("LLM_API_KEY")
)

def extract_intel(text):
    """智能提取股票和概念"""
    prompt = f"""
    任务：分析以下邮件，提取股票和概念的对应关系。
    
    【核心指令】：
    1. 找出邮件中提到的所有 A 股股票代码
    2. 为每只股票标注所属的概念/板块
    3. 如果只有中文名称，转换为 6 位数字代码
    4. 提取邮件中的热门概念列表
    
    邮件内容：
    {text[:8000]}
    
    输出纯 JSON：
    {{
      "codes": ["600519", "002156"],
      "concepts": ["白酒", "半导体"],
      "stock_concepts": {{"600519": "白酒", "002156": "半导体"}}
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
        
        match = re.search(r'```json\s*(\{.*?\})\s*```', content, re.DOTALL)
        if match: return json.loads(match.group(1))
        
        match = re.search(r'(\{.*\})', content, re.DOTALL)
        if match: return json.loads(match.group(1))
            
        return json.loads(content)
    except Exception as e:
        print(f"  ⚠️ 提取失败: {e}")
        return {"codes": [], "concepts": [], "stock_concepts": {}}

def batch_analyze(num_emails=16):
    """批量分析最近 N 封邮件"""
    print(f"📧 批量分析最近 {num_emails} 封邮件...")
    
    mail = imaplib.IMAP4_SSL("imap.gmail.com")
    mail.login(CFG["GMAIL_USER"], CFG["GMAIL_PASS"])
    mail.select("INBOX")
    
    _, msgs = mail.search(None, 'ALL')
    if not msgs[0]: 
        print("📭 邮箱为空")
        return
    
    all_ids = msgs[0].split()
    target_ids = all_ids[-num_emails:]  # 取最近 N 封
    
    print(f"🔍 共 {len(all_ids)} 封邮件，将分析最近 {len(target_ids)} 封")
    
    total_stocks = 0
    total_concepts = {}
    all_concepts_list = []
    
    for i, email_id in enumerate(target_ids):
        print(f"\n--- 邮件 {i+1}/{len(target_ids)} (ID: {email_id.decode()}) ---")
        
        try:
            _, data = mail.fetch(email_id, "(RFC822)")
            msg = email.message_from_bytes(data[0][1])
            
            # 提取邮件内容
            content = ""
            if msg.is_multipart():
                for part in msg.walk():
                    if part.get_content_type() == "text/plain":
                        content = part.get_payload(decode=True).decode('utf-8','ignore')
                        break
            else:
                content = msg.get_payload(decode=True).decode('utf-8','ignore')
            
            if not content:
                print("  ⚠️ 无内容，跳过")
                continue
            
            # 调用 LLM 分析
            intel = extract_intel(content)
            stock_concepts = intel.get("stock_concepts", {})
            concepts = intel.get("concepts", [])
            
            if stock_concepts:
                print(f"  ✅ 提取 {len(stock_concepts)} 只股票: {list(stock_concepts.keys())[:5]}...")
                update_concepts(stock_concepts)
                total_stocks += len(stock_concepts)
                total_concepts.update(stock_concepts)
            
            if concepts:
                all_concepts_list.extend(concepts)
                print(f"  🔥 概念: {concepts}")
                
        except Exception as e:
            print(f"  ❌ 处理失败: {e}")
            continue
    
    mail.logout()
    
    # 汇总报告
    print("\n" + "="*50)
    print("📊 批量分析完成")
    print(f"✅ 累计处理: {len(target_ids)} 封邮件")
    print(f"📈 累计股票: {total_stocks} 只")
    print(f"🔥 所有概念: {list(set(all_concepts_list))[:20]}...")
    
    # 显示当前 concept_db.json 内容
    db = load_concept_db()
    print(f"\n📁 concept_db.json 现有 {len(db)} 只股票的概念标签")
    # 显示前 10 条
    for i, (code, concepts) in enumerate(db.items()):
        if i >= 10: break
        print(f"  {code}: {concepts}")

if __name__ == "__main__":
    import sys
    n = int(sys.argv[1]) if len(sys.argv) > 1 else 16
    batch_analyze(n)
