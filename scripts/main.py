#!/usr/bin/env python3
"""新闻推送（重建版）：抓候选 -> 模型选 1 条 -> 大白话解读 -> PushPlus 微信。

调度：由外部计时器（cron-job.org）每 30 分钟调用 workflow_dispatch。
脚本自身有三道防线：
  1. 时段闸门：北京时间 07:00–23:59 之外不推
  2. 去重闸门：按内容指纹（标题+来源）永久去重，同一条新闻只推一次
  3. 频率闸门：25 分钟内已推过则跳过（配合 30 分钟触发，多触发兜底）
"""

import argparse
import hashlib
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
UA = {"User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) news-push/2.0"}

CHANNELS = ["AI 信息差", "钱眼", "红头一句话", "微博在吵什么",
            "刷屏现场", "隔岸观火", "编制观察", "吹牛弹药"]

# 同一栏目一天最多推几条（34 个时点远大于 8 个栏目，靠这个和 worth 判断控水）
DAY_CAP = 5
# 频率闸门：距上次成功推送少于多少分钟则跳过
GATE_MIN = 25
# 时段：起止小时，含起不含止
START_HOUR, END_HOUR = 7, 24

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


def env(name, default=""):
    """未定义的 Secret 在 Actions 里会注入空字符串，get 的默认值兜不住。"""
    return (os.environ.get(name) or default).strip()


def http_get(url, timeout=15):
    req = urllib.request.Request(url, headers=UA)
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return r.read()


def rss_items(url, source, limit=8):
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


def hotlist_items(url, source, limit=8):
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
    return items[:25]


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


def stable_key(title, source):
    """内容指纹：同一新闻无论模型怎么措辞，指纹一致。"""
    norm = re.sub(r"\W+", "", (title or "")).lower()
    return hashlib.sha1(f"{source}|{norm}".encode("utf-8")).hexdigest()[:16]


def pick_channel(now, state):
    counts = state.get("counts", {})
    last = state.get("last_channel", "")
    # 优先选没推满、且跟上一小时不同栏目的
    for ch in CHANNELS:
        if counts.get(ch, 0) < DAY_CAP and ch != last:
            return ch
    for ch in CHANNELS:
        if counts.get(ch, 0) < DAY_CAP:
            return ch
    return CHANNELS[now.hour % len(CHANNELS)]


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
{{"worth": true, "pick": 选中候选的序号, "title": "标题", "body": "markdown 正文"}}"""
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
        return None
    except Exception as e:
        print(f"  ! 模型调用失败: {e}", file=sys.stderr)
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

    if args.force_hour is None and not (START_HOUR <= hour < END_HOUR):
        print(f"SKIP {hour} 点不在推送时段（{START_HOUR}:00–{END_HOUR - 1}:59）")
        return

    today = now.date().isoformat()
    state = load(STATE, {})
    if state.get("date") != today:
        state = {"date": today, "counts": {}, "last_channel": "", "items": []}

    # 频率闸门
    last = state.get("last_push_at") or ""
    if last and args.force_hour is None:
        try:
            gap = (now - datetime.fromisoformat(last)).total_seconds() / 60
        except ValueError:
            gap = 999
        if gap < GATE_MIN:
            print(f"SKIP {gap:.0f} 分钟前刚推过")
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
    pick = result.get("pick")
    raw_item = items[pick - 1] if isinstance(pick, int) and 1 <= pick <= len(items) else None
    key = stable_key((raw_item or {}).get("title") or result.get("title", ""),
                     (raw_item or {}).get("source") or channel)
    if key in seen:
        print(f"SKIP 已推过: {seen[key].get('title', '')[:40]}")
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
        print("FAIL 推送失败，不落库，下次重试")
        return

    seen[key] = {"title": result["title"], "channel": channel,
                 "at": now.isoformat(timespec="seconds")}
    save(SEEN, seen)

    state["counts"][channel] = state["counts"].get(channel, 0) + 1
    state["last_channel"] = channel
    state["last_push_at"] = now.isoformat(timespec="seconds")
    state["items"] = (state.get("items", []) + [{
        "channel": channel, "title": result["title"], "key": key,
        "at": now.isoformat(timespec="seconds")}])[-100:]
    save(STATE, state)
    print("OK 已推送并落库")


if __name__ == "__main__":
    main()
