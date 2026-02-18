"""
[V8.0] 反爬工具模块
- 双层动态休眠 (Start Jitter + Interval Jitter)
- User-Agent 浏览器指纹池
"""
import random
import time
import logging

logger = logging.getLogger(__name__)

# 真实浏览器指纹池
USER_AGENTS = [
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.2 Safari/605.1.15",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:121.0) Gecko/20100101 Firefox/121.0",
    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/119.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/118.0.0.0 Safari/537.36 Edg/118.0.2088.76",
]


def twin_dynamic_sleep(stage="interval"):
    """
    模拟人类行为的非线性休眠
    - start: 破坏整点脉冲特征 (0~30s 漂移)
    - interval: 模拟阅读停顿 (2~4.5s)
    """
    if stage == "start":
        sleep_time = random.uniform(0, 30)
        logger.debug(f"[反爬] 启动抖动: {sleep_time:.1f}s")
        time.sleep(sleep_time)
    elif stage == "interval":
        sleep_time = random.uniform(2.0, 4.5)
        time.sleep(sleep_time)


def get_random_headers():
    """返回随机浏览器 Headers"""
    return {
        "User-Agent": random.choice(USER_AGENTS),
        "Accept": "text/html,application/json,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
        "Accept-Language": "zh-CN,zh;q=0.9,en;q=0.8",
        "Connection": "keep-alive",
    }
