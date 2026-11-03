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
            "刷屏现场", "隔岸观火", "编制观察", "吹牛弹药",
            "军事", "学界前沿", "陕西本地"]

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
    "军事": [
        ("Google News 军事", "https://news.google.com/rss/search?q=%E5%86%9B%E4%BA%8B+OR+%E5%9B%BD%E9%98%B2+OR+%E8%A3%85%E5%A4%87&hl=zh-CN&gl=CN&ceid=CN:zh-Hans"),
        ("Google News defense", "https://news.google.com/rss/search?q=military+OR+defense&hl=en-US&gl=US&ceid=US:en"),
    ],
    "学界前沿": [
        ("Google News 学术", "https://news.google.com/rss/search?q=NBER+OR+economics+research+OR+econometrics&hl=en-US&gl=US&ceid=US:en"),
        ("Google News 中文", "https://news.google.com/rss/search?q=%E7%BB%8F%E6%B5%8E%E5%AD%A6%E7%A0%94%E7%A9%B6+OR+%E8%AE%A1%E9%87%8F%E7%BB%8F%E6%B5%8E+OR+%E5%AE%8F%E8%A7%82%E7%BB%8F%E6%B5%8E&hl=zh-CN&gl=CN&ceid=CN:zh-Hans"),
    ],
    "陕西本地": [
        ("Google News 陕西", "https://news.google.com/rss/search?q=%E9%99%95%E8%A5%BF+%E6%94%BF%E7%AD%96+OR+%E7%BB%8F%E6%B5%8E+OR+%E5%9B%BD%E4%BC%81+OR+%E7%83%9F%E8%8D%89&hl=zh-CN&gl=CN&ceid=CN:zh-Hans"),
    ],
}

BACKGROUND = """牛佳豪，湘潭大学经济学硕士（统计学-金融统计方向），2029 届。
会用 Stata/SPSS/Excel，Python 工程能力弱，每周能投入约 5 小时。
关心 AI 应用层、金融与政策、体制内就业，喜欢能拿去跟人聊的硬料。"""

CHANNEL_ROLE = """- AI 信息差：AI 应用层新产品/新能力、大厂模型大迭代
- 钱眼：金融、股市、汇率、利率、大宗，跟钱包或家里生意有关
- 红头一句话：政策文件里真正影响普通人的那句
- 微博在吵什么 / 刷屏现场：热搜里值得知道的那条（含娱乐热点）
- 隔岸观火：国外大事，国内还没细讲
- 编制观察：考公、事业单位、国企的岗位与考试动向
- 吹牛弹药：能拿到饭桌上讲的硬事实或冷知识
- 军事：军事动态、装备、国防、国际军情
- 学界前沿：经济学、统计学新论文、宏观数据、研究方法
- 陕西本地：陕西政策、经济、国企、烟草、本地民生"""

STYLE = """输出 Markdown 正文，不要重复标题。结构：
1) 第一段「新闻解读」：基于候选提供的原文摘要，客观提炼 100–200 字纲要，包含核心事实、关键数字、新在哪，不加评论。
2) 第二段「值得思考」：讲讲普通人或他有什么机会、启发，尽量具体到「能做什么、多久见效」，2–4 句。
每个信息点独立成行，行间空一行。
不要写「跟你有啥关系」，不要写「值不值得花时间」，不要写来源名称。"""


def env(name, default=""):
    """未定义的 Secret 在 Actions 里会注入空字符串，get 的默认值兜不住。"""
    return (os.environ.get(name) or default).strip()


def http_get(url, timeout=15):
    req = urllib.request.Request(url, headers=UA)
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return r.read()


def extract_img(item):
    """从 RSS 条目提取一张新闻配图 URL：优先媒体扩展/enclosure，其次 description 里的 img。"""
    for el in item.iter():
        tag = el.tag.split("}")[-1] if "}" in el.tag else el.tag
        if tag == "content" and (el.get("medium") or "").lower() == "image":
            u = (el.get("url") or "").strip()
            if u:
                return u
    enc = item.find("enclosure")
    if enc is not None and (enc.get("type") or "").startswith("image"):
        u = (enc.get("url") or "").strip()
        if u:
            return u
    d = item.findtext("description") or ""
    m = re.search(r'<img[^>]+src=["\']([^"\']+)["\']', d, re.I)
    if m:
        return m.group(1).strip()
    return ""


def rss_items(url, source, limit=8):
    try:
        root = ET.fromstring(http_get(url))
    except Exception as e:
        print(f"  ! {source}: {e}", file=sys.stderr)
        return []
    out = []
    for item in root.iter("item"):
        title = (item.findtext("title") or "").strip()
        if not title:
            continue
        link = (item.findtext("link") or "").strip()
        desc = re.sub(r"<[^>]+>", " ", item.findtext("description") or "")
        desc = re.sub(r"\s+", " ", desc).strip()
        out.append({"title": title, "source": source, "link": link,
                    "desc": desc[:400], "img": extract_img(item)})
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
        if not t:
            continue
        link = r.get("url") or r.get("link") or ""
        img = r.get("pic") or r.get("img") or r.get("image") or ""
        out.append({"title": t, "source": source, "link": link, "desc": "", "img": img})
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
    listing = "\n".join(
        f"{i}. [{it['source']}] {it['title']}\n   摘要: {it.get('desc') or '（无）'}\n   链接: {it.get('link') or '（无）'}"
        for i, it in enumerate(items, 1))
    prompt = f"""下面是「{channel}」栏目今天抓到的候选标题。挑 1 条最值得他看的。

{BACKGROUND}

栏目定位：
{CHANNEL_ROLE}

候选：
{listing}

排除：跑分小涨、融资、纯情绪争吵、无意义撕逼、旧闻、标题党。
娱乐热点可推，但只选有梗、有公共讨论价值、能聊的，不推纯八卦和绯闻。
政治类只写官方已公开的政策、会议、人事、国际时事，不做评论、不猜内幕。
军事类只写公开报道，不臆测、不传播未经证实的战况传言。
一条都不值得推就返回 worth=false。

{STYLE}

只返回 JSON：
{{"worth": true, "pick": 选中候选的序号, "body": "markdown 正文（不含标题、不含原文链接，脚本会自动拼上）"}}"""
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


def md2html(md):
    md = md.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")
    md = re.sub(r"\*\*(.+?)\*\*", r"<b>\1</b>", md)
    return md.replace("\n", "<br>")


def push(title, content):
    token = env("PUSHPLUS_TOKEN")
    if not token:
        raise SystemExit("缺少 PUSHPLUS_TOKEN")
    body = json.dumps({"token": token, "title": title,
                       "content": content, "template": "html"}).encode()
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

    seen = load(SEEN, {})

    channel = pick_channel(now.replace(hour=hour), state)
    items = collect(channel)
    fresh = [it for it in items
             if stable_key(it["title"], it.get("source") or channel) not in seen]
    if not fresh:
        # 本栏目候选都推过了，换下一个有未推候选的栏目
        for ch in CHANNELS:
            if ch == channel:
                continue
            alt = collect(ch)
            alt_fresh = [it for it in alt
                         if stable_key(it["title"], it.get("source") or ch) not in seen]
            if alt_fresh:
                channel, items, fresh = ch, alt, alt_fresh
                break
    print(f"栏目: {channel}，候选 {len(items)} 条，未推 {len(fresh)} 条")
    if not fresh:
        print("SKIP 所有栏目的候选都推过了")
        return

    result = call_llm(channel, fresh)
    if result is None:
        print("SKIP 未配置 LLM_API_KEY 或模型调用失败，本轮不发")
        return
    if not result.get("worth"):
        print("SKIP 模型判断没有值得推的")
        return

    pick = result.get("pick")
    raw_item = fresh[pick - 1] if isinstance(pick, int) and 1 <= pick <= len(fresh) else None
    if raw_item is None:
        print("SKIP pick 序号无效")
        return
    key = stable_key(raw_item["title"], raw_item.get("source") or channel)

    body = (result.get("body") or "").strip()
    html = md2html(body)
    link = (raw_item.get("link") or "").replace("&", "&amp;").replace('"', "%22")
    if link:
        html += f'<br><br>原文链接：<a href="{link}">{link}</a>'
    img = (raw_item.get("img") or "").replace("&", "&amp;").replace('"', "%22")
    if img.startswith("https://"):
        html += f'<br><br><img src="{img}" style="max-width:100%" />'

    title = f"{channel}｜{raw_item['title']}"
    print("\n" + title + "\n" + body)
    if args.dry_run:
        print("\n[DRY-RUN] 未推送")
        return

    resp = push(title, html)
    ok = '"code":200' in resp or '"code": 200' in resp
    print(f"\n推送结果: {resp}")
    if not ok:
        print("FAIL 推送失败，不落库，下次重试")
        return

    seen[key] = {"title": raw_item["title"], "channel": channel,
                 "at": now.isoformat(timespec="seconds")}
    save(SEEN, seen)

    state["counts"][channel] = state["counts"].get(channel, 0) + 1
    state["last_channel"] = channel
    state["last_push_at"] = now.isoformat(timespec="seconds")
    state["items"] = (state.get("items", []) + [{
        "channel": channel, "title": raw_item["title"], "key": key,
        "at": now.isoformat(timespec="seconds")}])[-100:]
    save(STATE, state)
    print("OK 已推送并落库")


if __name__ == "__main__":
    main()
