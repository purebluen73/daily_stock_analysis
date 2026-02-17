#!/usr/bin/env python3
"""
紧急控制器 - 独立于 tg_bot.py 运行
只读最新消息检查是否有 /kill，不影响主 bot 的 offset
"""
import os, time, requests

CFG = {}
with open("config.toml") as f:
    for line in f:
        if "=" in line: 
            k, v = line.split("=", 1)
            CFG[k.strip()] = v.strip().replace('"', '').replace("'", "")

TG_TOKEN = CFG.get("TG_BOT_TOKEN")
TG_CHAT_ID = CFG.get("TG_CHAT_ID")
API_BASE = f"https://api.telegram.org/bot{TG_TOKEN}"
FORCE_RESTART_FILE = "/opt/daily_stock_analysis/.force_restart"

def send_message(text, chat_id):
    try:
        requests.post(f"{API_BASE}/sendMessage", data={"chat_id": chat_id, "text": text}, timeout=5)
    except: pass

def main():
    print("🚨 Emergency Watcher v2 启动 (只读模式)")
    last_checked_id = 0
    
    while True:
        try:
            # 只读取最新1条消息，不移动offset（使用 offset=-1, limit=1 窥视）
            resp = requests.get(f"{API_BASE}/getUpdates", 
                               params={"offset": -1, "limit": 1}, 
                               timeout=5).json()
            
            if resp.get("ok") and resp.get("result"):
                u = resp["result"][0]
                update_id = u["update_id"]
                
                # 防止重复处理同一条消息
                if update_id <= last_checked_id:
                    time.sleep(5)
                    continue
                
                msg = u.get("message", {})
                chat_id = msg.get("chat", {}).get("id")
                text = msg.get("text", "").strip()
                
                # 只处理管理员的 /kill 命令
                if str(chat_id) == str(TG_CHAT_ID) and text == "/kill":
                    print(f"[{time.strftime('%H:%M:%S')}] 收到 /kill 命令！")
                    send_message("🚨 紧急重启已触发！\n(watchdog 将在 1 分钟内重启 bot)", chat_id)
                    
                    # 创建强制重启标记文件
                    with open(FORCE_RESTART_FILE, "w") as f:
                        f.write(str(time.time()))
                    
                    last_checked_id = update_id
                else:
                    last_checked_id = update_id
        
        except Exception as e:
            print(f"轮询错误: {e}")
        
        time.sleep(5)  # 5秒检查一次

if __name__ == "__main__":
    main()
