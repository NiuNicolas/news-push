#!/usr/bin/env python3
"""每小时热点推送：抓新闻 -> 模型选 1 条 -> 大白话解读 -> PushPlus 推微信。纯标准库。"""

import argparse
import json
import os
import re
import sys
import urllib.error
import urllib.request
import xml.etree.ElementTree as ET
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
STATE = ROOT / "state" / "state.json"
SEEN = ROOT / "state" / "seen.json"
CST = timezone(timedelta(hours=8))
UA = {"User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) news-push/1.0"}

HOUR_PLAN = {
    8: "红头一句话", 9: "钱眼", 10: "AI 信息差", 11: "微博在吵什么",
    12: "刷屏现场", 13: "隔岸观火", 14: "AI 信息差", 15: "编制观察",
    16: "钱眼", 17: "微博在吵什么", 18: "吹牛弹药", 19: "隔岸观火",
    20: "AI 信息差", 21: "吹牛弹药", 22: "红头一句话", 23: "吹牛弹药",
}
CHANNELS = ["AI 信息差", "钱眼", "红头一句话", "微博在吵什么",
            "刷屏现场", "隔岸观火", "编制观察", "吹牛弹药"]

FEEDS = {
    "AI 信息差": [
        ("HN", "https://hnrss.org/frontpage"),
        ("TechCrunch AI", "https://techcrunch.com/category/artificial-intelligence/feed/"),
        ("Google News AI", "https://news.google.com/rss/search?q=AI+agent+OR+OpenAI+OR+Anthropic+OR+Gemini&hl=en-US&gl=US&ceid=US:en"),
    ],
    "钱眼": [
        ("Google News 财经", "https://news.google.com/rss/search?q=%E5%A4%AE%E8%A1%8C+OR+%E9%99%8D%E5%87%86+OR+%E5%88%A9%E7%8E%87+OR+A%E8%82%A1+OR+%E6%B1%87%E7%8E%87&hl=zh-CN&gl=CN&ceid=CN:zh-Hans"),
        ("Reuters 市场", "https://news.google.com/rss/search?q=site:reuters.com+markets+OR+fed+OR+yuan&hl=en-US&gl=US&ceid=US:en"),
    ],
    "红头一句话": [
        ("中国政府网", "https://news.google.com/rss/search?q=site:gov.cn+%E9%80%9A%E7%9F%A5+OR+%E6%84%8F%E8%A7%81+OR+%E5%86%B3%E5%AE%9A&hl=zh-CN&gl=CN&ceid=CN:zh-Hans"),
        ("部委政策", "https://news.google.com/rss/search?q=%E5%9B%BD%E5%8A%A1%E9%99%A2+OR+%E9%83%A8%E5%A7%94+OR+%E6%94%BF%E7%AD%96&hl=zh-CN&gl=CN&ceid=CN:zh-Hans"),
    ],
    "微博在吵什么": [
        ("微博热搜", "https://api.vvhan.com/api/hotlist/wbHot"),
        ("微博镜像", "https://rsshub.app/weibo/search/hot"),
        ("Google News 热词", "https://news.google.com/rss/search?q=%E7%83%AD%E6%90%9C+OR+%E7%83%AD%E7%82%B9&hl=zh-CN&gl=CN&ceid=CN:zh-Hans"),
    ],
    "刷屏现场": [
        ("抖音热榜", "https://api.vvhan.com/api/hotlist/douyinHot"),
        ("抖音镜像", "https://rsshub.app/douyin/hot"),
        ("Google News 短视频", "https://news.google.com/rss/search?q=%E6%8A%96%E9%9F%B3+OR+%E7%9F%AD%E8%A7%86%E9%A2%91+OR+%E7%9B%B4%E6%92%AD&hl=zh-CN&gl=CN&ceid=CN:zh-Hans"),
    ],
    "隔岸观火": [
        ("BBC 国际", "https://feeds.bbci.co.uk/news/world/rss.xml"),
        ("Reuters 国际", "https://news.google.com/rss/search?q=site:reuters.com+world&hl=en-US&gl=US&ceid=US:en"),
    ],
    "编制观察": [
        ("考公考编", "https://news.google.com/rss/search?q=%E5%85%AC%E5%8A%A1%E5%91%98+OR+%E4%BA%8B%E4%B8%9A%E5%8D%95%E4%BD%8D+OR+%E5%9B%BD%E4%BC%81+%E6%8B%9B%E8%81%98&hl=zh-CN&gl=CN&ceid=CN:zh-Hans"),
    ],
    "吹牛弹药": [
        ("HN", "https://hnrss.org/frontpage"),
        ("BBC 科技", "https://feeds.bbci.co.uk/news/technology/rss.xml"),
        ("Google News 科学", "https://news.google.com/rss/search?q=%E7%A7%91%E5%AD%A6+OR+%E7%A0%94%E7%A9%B6+%E7%AA%81%E7%A0%B4&hl=zh-CN&gl=CN&ceid=CN:zh-Hans"),
    ],
}

BACKGROUND = """牛佳豪，湘潭大学经济学硕士（统计学-金融统计方向），2029 届。
会用 Stata/SPSS/Excel，Python 工程能力弱，每周能投入约 5 小时。
关心 AI 应用层、金融与政策、体制内就业，喜欢能拿去跟人聊的硬料。"""

CHANNEL_ROLE = """- AI 信息差：AI 应用层新产品/新能力、大厂模型大迭代
- 钱眼：金融、股市、汇率、利率、大宗，跟钱包或家里生意有关
- 红头一句话：政策文件里真正影响普通人的那句
- 微博在吵什么 / 刷屏现场：热搜里值得知道的那条
- 隔岸观火：国外大事，国内还没细讲
- 编制观察：考公、事业单位、国企的岗位与考试动向
- 吹牛弹药：能拿到饭桌上讲的硬事实或冷知识"""

STYLE = """写 300 字以内，全大白话，不堆术语。结构：
1) 标题：一句话说清发生了什么
2) 一段：这事到底是什么
3) 一段：**跟你有啥关系**（按栏目变形）
4) 最后一句：值不值得花时间（现在就能用 / 值得排期 / 先别碰）
5) 来源名称
每个信息点独立成行，行间空一行。"""


def http_get(url, timeout=15):
    req = urllib.request.Request(url, headers=UA)
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return r.read()


def rss_items(url, source, limit=6):
    try:
        root = ET.fromstring(http_get(url))
    except Exception as e:
        print(f"  ! {source}: {e}", file=sys.stderr)
        return []
    out = []
    for item in root.iter("item"):
        title = (item.findtext("title") or "").strip()
        if title:
            out.append({"title": title, "source": source})
        if len(out) >= limit:
            break
    return out


def hotlist_items(url, source, limit=6):
    try:
        data = json.loads(http_get(url))
    except Exception as e:
        print(f"  ! {source}: {e}", file=sys.stderr)
        return []
    out = []
    for r in (data.get("data") or [])[:limit]:
        t = r.get("title") or r.get("name") or ""
        if t:
            out.append({"title": t, "source": source})
    return out


def collect(channel):
    items, seen = [], set()
    for source, url in FEEDS.get(channel, []):
        rows = hotlist_items(url, source) if "vvhan" in url else rss_items(url, source)
        for r in rows:
            k = re.sub(r"\W+", "", r["title"])[:40]
            if k not in seen:
                seen.add(k)
                items.append(r)
    return items[:20]


def load(path, default):
    if path.exists():
        try:
            return json.loads(path.read_text(encoding="utf-8"))
        except json.JSONDecodeError:
            pass
    return default


def save(path, data):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data, ensure_ascii=False, indent=2), encoding="utf-8")


def pick_channel(now, state):
    plan = HOUR_PLAN.get(now.hour, "AI 信息差")
    counts = state.get("counts", {})
    if counts.get(plan, 0) < 3:
        return plan
    for ch in CHANNELS:
        if counts.get(ch, 0) < 3:
            return ch
    return plan


def env(name, default=""):
    """未定义的 Secret 在 Actions 里会注入空字符串，get 的默认值兜不住，必须用 or。"""
    return (os.environ.get(name) or default).strip()


def call_llm(channel, items):
    api_key = env("LLM_API_KEY")
    if not api_key:
        print("SKIP 未配置 LLM_API_KEY，本轮不发")
        return None
    base = env("LLM_BASE_URL", "https://api.deepseek.com").rstrip("/")
    if not re.match(r"^https?://", base):
        print(f"  ! LLM_BASE_URL 非法（{base!r}），回退默认 DeepSeek")
        base = "https://api.deepseek.com"
    model = env("LLM_MODEL", "deepseek-chat") or "deepseek-chat"
    listing = "\n".join(f"{i}. [{it['source']}] {it['title']}"
                        for i, it in enumerate(items, 1))
    prompt = f"""下面是「{channel}」栏目今天抓到的候选标题。挑 1 条最值得他看的。

{BACKGROUND}

栏目定位：
{CHANNEL_ROLE}

候选：
{listing}

排除：跑分小涨、融资、明星八卦、纯情绪争吵、旧闻、标题党。
政治类只写官方已公开的政策、会议、人事、国际时事，不做评论、不猜内幕。
一条都不值得推就返回 worth=false。

{STYLE}

只返回 JSON：
{{"worth": true, "key": "英文短横线事件标签", "title": "标题", "body": "markdown 正文"}}"""
    body = json.dumps({
        "model": model,
        "messages": [
            {"role": "system", "content": "你是严格的新闻编辑，宁可放弃也不凑数。只输出 JSON。"},
            {"role": "user", "content": prompt},
        ],
        "temperature": 0.6,
        "response_format": {"type": "json_object"},
    }).encode()
    req = urllib.request.Request(
        f"{base}/chat/completions", data=body,
        headers={"Content-Type": "application/json",
                 "Authorization": f"Bearer {api_key}"})
    try:
        with urllib.request.urlopen(req, timeout=90) as r:
            raw = json.loads(r.read().decode())["choices"][0]["message"]["content"]
    except urllib.error.HTTPError as e:
        detail = e.read().decode(errors="replace")[:300]
        print(f"  ! 模型接口 HTTP {e.code}: {detail}", file=sys.stderr)
        print(f"  ! 请求地址: {base}/chat/completions  模型: {model}", file=sys.stderr)
        return None
    except Exception as e:
        print(f"  ! 模型调用失败: {e}", file=sys.stderr)
        print(f"  ! 请求地址: {base}/chat/completions  模型: {model}", file=sys.stderr)
        return None
    raw = re.sub(r"^```(?:json)?|```$", "", raw.strip(), flags=re.M).strip()
    try:
        return json.loads(raw)
    except json.JSONDecodeError:
        print("  ! 模型返回不是合法 JSON", file=sys.stderr)
        return None


def push(title, content):
    token = env("PUSHPLUS_TOKEN")
    if not token:
        raise SystemExit("缺少 PUSHPLUS_TOKEN")
    body = json.dumps({"token": token, "title": title,
                       "content": content, "template": "markdown"}).encode()
    req = urllib.request.Request("https://www.pushplus.plus/send", data=body,
                                 headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=20) as r:
        return r.read().decode()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--force-hour", type=int, default=None)
    args = ap.parse_args()

    now = datetime.now(CST)
    hour = now.hour if args.force_hour is None else args.force_hour
    if args.force_hour is None and not 8 <= hour <= 23:
        print(f"SKIP {hour} 点不在推送时段")
        return

    today = now.date().isoformat()
    state = load(STATE, {})
    if state.get("date") != today:
        state = {"date": today, "counts": {}, "last_channel": "", "items": []}

    # 冗余触发闸门：脚本挂了两个 cron，同一小时内只允许推一条
    last = state.get("last_push_at") or ""
    if last and args.force_hour is None:
        try:
            gap = (now - datetime.fromisoformat(last)).total_seconds() / 60
        except ValueError:
            gap = 999
        if gap < 50:
            print(f"SKIP {gap:.0f} 分钟前刚推过，冗余触发跳过")
            return

    channel = pick_channel(now.replace(hour=hour), state)
    print(f"栏目: {channel}")
    items = collect(channel)
    print(f"候选: {len(items)} 条")
    if not items:
        print("SKIP 该栏目没抓到候选")
        return

    result = call_llm(channel, items)
    if result is None:
        print("SKIP 未配置 LLM_API_KEY 或模型调用失败，本轮不发")
        return
    if not result.get("worth"):
        print("SKIP 模型判断没有值得推的")
        return

    seen = load(SEEN, {})
    key = result.get("key") or f"{channel}-{hour}"
    if key in seen:
        print(f"SKIP 已推过: {seen[key].get('title')}")
        return

    title = f"{channel} {now.strftime('%m/%d %H:%M')}｜{result['title']}"
    print("\n" + title + "\n" + result["body"])
    if args.dry_run:
        print("\n[DRY-RUN] 未推送")
        return

    resp = push(title, result["body"])
    ok = '"code":200' in resp or '"code": 200' in resp
    print(f"\n推送结果: {resp}")
    if not ok:
        return

    seen[key] = {"title": result["title"], "channel": channel,
                 "at": now.isoformat(timespec="seconds")}
    save(SEEN, seen)

    state["counts"][channel] = state["counts"].get(channel, 0) + 1
    state["last_channel"] = channel
    state["last_push_at"] = now.isoformat(timespec="seconds")
    state["items"] = (state.get("items", []) + [{
        "channel": channel, "title": result["title"], "key": key,
        "at": now.isoformat(timespec="seconds")}])[-60:]
    save(STATE, state)


if __name__ == "__main__":
    main()
