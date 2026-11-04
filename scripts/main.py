#!/usr/bin/env python3
"""新闻推送（成品版）：抓候选 -> 模型选 1 条 -> 大白话解读 -> PushPlus 微信。

调度：由外部计时器（cron-job.org）每 30 分钟调用 workflow_dispatch。
脚本自带多道防线：
  1. 时段闸门：北京时间 07:00–23:59 之外不推
  2. 事件级去重：模型输出稳定 event 标识，跨源同事件只推一次；无 event 时回退标题指纹
  3. 每次触发都推新料：模型选到已推过的事件就剔除重试，绝不跳过
  4. 每日心跳：每天 7 点档推「昨日链路报告」，收不到即说明链路断了
  5. 失败告警：模型调用失败时直接告警到微信，不再静默
  6. 内容沉淀：每条推送同时写进 archive/YYYY-MM.md，攒成可检索的信息差笔记
  7. 周日复盘：每周日 20 点档推「本周值得思考 Top3 + 一件可动手的事」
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
ARCHIVE = ROOT / "archive"
CST = timezone(timedelta(hours=8))
UA = {"User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) news-push/3.0"}

CHANNELS = ["AI 信息差", "财经新闻", "红头一句话", "微博在吵什么",
            "刷屏现场", "隔岸观火", "编制观察", "吹牛弹药",
            "军事", "学界前沿", "陕西本地"]

# 同一栏目一天最多推几条（34 个时点远大于 11 个栏目，靠这个和 worth 判断控水）
DAY_CAP = 5
# 时段：起止小时，含起不含止
START_HOUR, END_HOUR = 7, 24
# 每日心跳的触发小时；周日复盘的小时与星期
HEARTBEAT_HOUR = 7
REVIEW_HOUR, REVIEW_WEEKDAY = 20, 6

# 按时段偏好：让内容跟着作息走，而不是机械轮换（仅影响排序，不影响上限与去重）
HOUR_PREF = [
    ((7, 11),  ["AI 信息差", "学界前沿", "财经新闻"]),
    ((11, 14), ["财经新闻", "红头一句话", "陕西本地"]),
    ((14, 18), ["编制观察", "红头一句话", "学界前沿"]),
    ((18, 24), ["吹牛弹药", "军事", "隔岸观火", "微博在吵什么", "刷屏现场"]),
]

FEEDS = {
    "AI 信息差": [
        ("HN", "https://hnrss.org/frontpage"),
        ("TechCrunch AI", "https://techcrunch.com/category/artificial-intelligence/feed/"),
        ("Google News AI", "https://news.google.com/rss/search?q=AI+agent+OR+OpenAI+OR+Anthropic+OR+Gemini&hl=en-US&gl=US&ceid=US:en"),
    ],
    "财经新闻": [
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
        ("Google News 军事", "https://news.google.com/rss/search?q=%E5%86%9B%E4%BA%8B+OR+%E5%9B%BD%E9%98%B2+OR+%E8%A3%85%E5%A4%87+OR+%E6%88%98%E5%8C%BA&hl=zh-CN&gl=CN&ceid=CN:zh-Hans"),
        ("Reuters 国防", "https://news.google.com/rss/search?q=site:reuters.com+defense+OR+military+OR+navy&hl=en-US&gl=US&ceid=US:en"),
    ],
    "学界前沿": [
        ("Google News 经济学", "https://news.google.com/rss/search?q=%E7%BB%8F%E6%B5%8E%E5%AD%A6+OR+%E8%AE%A1%E9%87%8F+OR+%E7%BB%9F%E8%AE%A1+%E7%A0%94%E7%A9%B6&hl=zh-CN&gl=CN&ceid=CN:zh-Hans"),
        ("arXiv 统计", "https://news.google.com/rss/search?q=site:arxiv.org+statistics+OR+econometrics+OR+causal&hl=en-US&gl=US&ceid=US:en"),
    ],
    "陕西本地": [
        ("Google News 陕西", "https://news.google.com/rss/search?q=%E9%99%95%E8%A5%BF+OR+%E8%A5%BF%E5%AE%89+OR+%E7%83%9F%E8%8D%89+OR+%E5%9B%BD%E4%BC%81&hl=zh-CN&gl=CN&ceid=CN:zh-Hans"),
    ],
}

BACKGROUND = """下面描述的是读者（收件人）本人。写正文时一律用第二人称「你」直接对他说话，不要用「他」。

牛佳豪，2001 年生，陕西咸阳人，湘潭大学商学院经济学硕士（统计学-金融统计方向），2029 届毕业。

他的履历不是一条直线，写稿时要用这些经历去找共鸣点：
- 本科读材料化学，大二入伍（南部战区海军），2022 年退役复学转金融——他有军旅背景，对军事、装备、国防天然有判断力。
- 2023-2025 年自己经营过一家 15 间房的民宿「红桃A」，做过成本控制、定价、获客，一年回本后整体转让——他懂生意，不是纯书斋型学生。
- 现在是班级团支书、就业办研究生助管、宏观经济学助教，已转正正式党员——熟悉高校行政与就业场景。

技能盘：
- 熟练：Stata / SPSS / Excel，能做数据清洗、统计建模、计量回归。
- Python 偏弱，但够做小工具、跑脚本、接接口。
- 专业对口：金融统计、计量经济学、因果推断、文献处理。

真实关切（写「值得思考」时对准这些，而不是泛泛的"普通人"）：
- 职业：目标是 2029 年进体制内（国考、省考、陕西中烟、烟草专卖局），要"稳定 + 有自己的时间做想做的事"。他对 AI 应用层（personal agent、工作流自动化）最感兴趣，想用 AI 把重复事务外包出去。
- 学术：要写论文、读文献、做统计分析，关注能减轻这些负担的工具和方法。
- 社交：喜欢能拿到饭桌上聊的硬料、冷知识，带点"信息差"的谈资。
- 地域：陕西本地的政策、国企、烟草行业动向对他最直接。

信息口味：讨厌套路和正确的废话，喜欢有具体落点、有个人视角、能发散的观点。宁可一条精准的洞见，不要十条正确的空话。"""

CHANNEL_ROLE = """- AI 信息差：AI 应用层新产品/新能力、大厂模型大迭代
- 财经新闻：金融、股市、汇率、利率、大宗，跟钱包或家里生意有关
- 红头一句话：政策文件里真正影响普通人的那句
- 微博在吵什么 / 刷屏现场：热搜里值得知道的那条（含娱乐热点）
- 隔岸观火：国外大事，国内还没细讲
- 编制观察：考公、事业单位、国企的岗位与考试动向
- 吹牛弹药：能拿到饭桌上讲的硬事实或冷知识
- 军事：军事动态、装备、国防、国际军情
- 学界前沿：经济学、统计学新论文、宏观数据、研究方法
- 陕西本地：陕西政策、经济、国企、烟草、本地民生"""

STYLE = """输出 Markdown 正文，用分级标题，不要重复标题。正文一律用第二人称「你」直接对读者说话（推送是读者本人看的，禁止用「他」）。

**一、新闻解读**
提炼新闻主要内容和思想，100–300 字，让读者快速获取知识。客观转述，不加评论。

**二、值得思考**
针对读者的多重身份（退役军人、做过生意、统计研究生、备考体制内），挑最有料的维度写。几个维度、每个写多深，看新闻本身的料有多少，灵活把握。可从下面这些角度选（或自创更妙的）：
- 学术：这条新闻里的方法、数据或工具，能不能用进你的统计/计量研究？能的话具体怎么用。
- 认知：一个反常识的结论，纠正一个普遍误解。
- 生意：懂成本、定价、获客的人，这条新闻有什么商业直觉上的启发。
- 职业/体制内：对考公、烟草、国企或 AI+政务有什么具体含义、该怎么做。
- 工具：一个今晚就能动手试的小方法、小工具，说清第一步怎么走。
- 趋势：这条新闻背后那个会持续 2-3 年、且跟你有关的趋势。
- 谈资：能不能作为饭桌上一个有信息量的谈点，一两句话说清。

要求：
- 字数灵活，不设硬上限：料足的新闻多写两句、料浅的少写，意思表达完整、不啰嗦、不硬凑就行。多维度该有要有，靠精炼、不靠堆字数。
- 直接给分析和启发，不要复述读者的经历或身份（比如「你经营过 15 间房民宿」「你在备考体制内」这类已知事实），背景你已知，直接说结论和怎么做。
- 给具体落点，别喊口号；发散但别跑题。
- 禁止反复提「每周 5 小时」；禁止「值得关注」「是大趋势」这类空话。
- 用「你」直接对读者说话，不要泛泛写「普通人」。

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
    """标题级指纹（候选阶段粗过滤用）。"""
    norm = re.sub(r"\W+", "", (title or "")).lower()
    return hashlib.sha1(f"{source}|{norm}".encode("utf-8")).hexdigest()[:16]


def normalize_event(s):
    """事件级去重键：统一小写、非字母数字转短横线。"""
    s = re.sub(r"[^a-z0-9\u4e00-\u9fff]+", "-", (s or "").lower()).strip("-")
    return s[:48]


def channel_order(hour):
    """按当前小时返回栏目优先顺序（时段匹配，只影响排序）。"""
    pref = []
    for (a, b), chs in HOUR_PREF:
        if a <= hour < b:
            pref = chs
            break
    return pref + [ch for ch in CHANNELS if ch not in pref]


def pick_channel(now, state):
    counts = state.get("counts", {})
    last = state.get("last_channel", "")
    order = channel_order(now.hour)
    for ch in order:
        if counts.get(ch, 0) < DAY_CAP and ch != last:
            return ch
    for ch in order:
        if counts.get(ch, 0) < DAY_CAP:
            return ch
    return order[0]


def _llm_complete(prompt, system, temperature=0.6):
    api_key = env("LLM_API_KEY")
    if not api_key:
        print("SKIP 未配置 LLM_API_KEY")
        return None
    base = env("LLM_BASE_URL", "https://api.deepseek.com").rstrip("/")
    if not re.match(r"^https?://", base):
        print(f"  ! LLM_BASE_URL 非法（{base!r}），回退默认 DeepSeek")
        base = "https://api.deepseek.com"
    model = env("LLM_MODEL", "deepseek-chat") or "deepseek-chat"
    body = json.dumps({
        "model": model,
        "messages": [
            {"role": "system", "content": system},
            {"role": "user", "content": prompt},
        ],
        "temperature": temperature,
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


def call_llm(channel, items, seen_titles):
    listing = "\n".join(
        f"{i}. [{it['source']}] {it['title']}\n   摘要: {it.get('desc') or '（无）'}\n   链接: {it.get('link') or '（无）'}"
        for i, it in enumerate(items, 1))
    prompt = f"""下面是「{channel}」栏目今天抓到的候选标题。挑 1 条最值得推给读者的。

{BACKGROUND}

栏目定位：
{CHANNEL_ROLE}

候选：
{listing}

已推过的事件标题（不要选同一件事的新闻，哪怕标题写法不同）：
{seen_titles or '（暂无）'}

排除：跑分小涨、融资、纯情绪争吵、无意义撕逼、旧闻、标题党。
娱乐热点可推，但只选有梗、有公共讨论价值、能聊的，不推纯八卦和绯闻。
政治类只写官方已公开的政策、会议、人事、国际时事，不做评论、不猜内幕。
军事类只写公开报道，不臆测、不传播未经证实的战况传言。
一条都不值得推就返回 worth=false。

{STYLE}

只返回 JSON：
{{"worth": true, "pick": 选中候选的序号, "event": "事件稳定标识（英文小写短横线，同一事件永远用同一个，如 openai-agent-sdk）", "body": "markdown 正文（不含标题、不含原文链接，脚本会自动拼上）"}}"""
    return _llm_complete(prompt, "你是严格的新闻编辑，宁可放弃也不凑数。只输出 JSON。")


def call_review(titles):
    prompt = f"""这是本周推给读者的新闻清单，一行一条：

{titles}

请把这一周的碎片串成认知，输出 JSON：
{{"worth": true, "body": "markdown 正文"}}

正文结构（正文用第二人称「你」直接对读者说话，禁止用「他」）：
**本周值得思考 Top 3**
1. ……（一句话点题 + 一句为什么对你有意义）
2. ……
3. ……

**今晚就能动手的一件事**
（具体到第一步怎么走）

要求：发散、有观点、有个人视角，直接给分析不复述事实，不套模板、不喊口号。"""
    return _llm_complete(prompt, "你是读者的私人信息助理，把碎片信息提炼成认知。只输出 JSON。")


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


def push_ok(resp):
    return '"code":200' in resp or '"code": 200' in resp


def append_archive(channel, title, body, link, now):
    f = ARCHIVE / f"{now.strftime('%Y-%m')}.md"
    f.parent.mkdir(parents=True, exist_ok=True)
    entry = (f"\n---\n\n## {channel}｜{title}\n\n{body}\n\n"
             f"原文链接：{link}\n" if link else
             f"\n---\n\n## {channel}｜{title}\n\n{body}\n")
    with open(f, "a", encoding="utf-8") as fh:
        fh.write(entry)


def maybe_heartbeat(now, state, seen, dry):
    """每日 7 点档推一次「昨日链路报告」。收不到即说明链路断了。"""
    if now.hour != HEARTBEAT_HOUR:
        return
    today = now.date().isoformat()
    if state.get("heartbeat_date") == today:
        return
    yday = (now - timedelta(days=1)).strftime("%Y-%m-%d")
    cnt = sum(1 for v in seen.values() if str(v.get("at", "")).startswith(yday))
    msg = f"早安。昨日共推送 {cnt} 条。\n\n链路正常，今天继续。"
    if dry:
        print(f"[DRY-RUN] 心跳：昨日 {cnt} 条")
        return
    resp = push(f"日报｜{now.strftime('%m/%d')} 链路正常", md2html(msg))
    print(f"心跳推送: {resp}")
    if push_ok(resp):
        state["heartbeat_date"] = today
        save(STATE, state)


def maybe_weekly_review(now, state, seen, dry):
    """每周日 20 点档推「本周值得思考 Top3 + 一件可动手的事」。"""
    if now.weekday() != REVIEW_WEEKDAY or now.hour != REVIEW_HOUR:
        return
    today = now.date().isoformat()
    if state.get("review_date") == today:
        return
    cutoff = (now - timedelta(days=7)).isoformat()
    week = [f"{v.get('channel', '')}｜{v.get('title', '')}"
            for v in seen.values() if str(v.get("at", "")) >= cutoff]
    if len(week) < 3:
        print("SKIP 本周推送不足 3 条，不出复盘")
        return
    result = call_review("\n".join(week))
    if result is None or not result.get("worth"):
        print("SKIP 复盘生成失败或为空")
        return
    body = (result.get("body") or "").strip()
    if dry:
        print(f"[DRY-RUN] 周复盘（{len(week)} 条素材）\n{body}")
        return
    resp = push(f"每周复盘｜{now.strftime('%m/%d')}", md2html(body))
    print(f"复盘推送: {resp}")
    if push_ok(resp):
        state["review_date"] = today
        save(STATE, state)


def maybe_alert(text, key, now, state, dry):
    """同一告警类型每天最多发一次，不刷屏。"""
    today = now.date().isoformat()
    alerts = state.setdefault("alerts", {})
    if alerts.get(key) == today:
        print(f"SKIP 今日已告警过: {key}")
        return
    if dry:
        print(f"[DRY-RUN] 告警: {text}")
        return
    resp = push("⚠️ 系统告警", md2html(text))
    print(f"告警推送: {resp}")
    if push_ok(resp):
        alerts[key] = today
        save(STATE, state)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--force-hour", type=int, default=None)
    args = ap.parse_args()

    now = datetime.now(CST)
    hour = now.hour if args.force_hour is None else args.force_hour
    # 逻辑时钟：force-hour 测试时用它统一 hour/weekday 判断；生产时等价于 now
    clock = now.replace(hour=hour, minute=0, second=0, microsecond=0)

    if args.force_hour is None and not (START_HOUR <= hour < END_HOUR):
        print(f"SKIP {hour} 点不在推送时段（{START_HOUR}:00–{END_HOUR - 1}:59）")
        return

    today = now.date().isoformat()
    state = load(STATE, {})
    if state.get("date") != today:
        state = {"date": today, "counts": {}, "last_channel": "",
                 "items": [], "alerts": {}, "heartbeat_date": "", "review_date": ""}
    seen = load(SEEN, {})

    # 确保 archive 目录存在（workflow 的 git add archive/ 才不会报错）
    ARCHIVE.mkdir(parents=True, exist_ok=True)
    (ARCHIVE / ".gitkeep").touch(exist_ok=True)

    # 1) 每日心跳（7 点档，独立于新闻，不占频率闸门）
    maybe_heartbeat(clock, state, seen, args.dry_run)

    # 2) 周日复盘（周日 20 点档，独立于新闻）
    maybe_weekly_review(clock, state, seen, args.dry_run)

    # 3) 新闻推送主流程（无频率闸门：每次触发都推一条没推过的新料）
    if not env("LLM_API_KEY"):
        print("SKIP 未配置 LLM_API_KEY，本轮不发")
        return

    channel = pick_channel(clock, state)
    items = collect(channel)
    fresh = [it for it in items
             if stable_key(it["title"], it.get("source") or channel) not in seen]
    if not fresh:
        for ch in channel_order(hour):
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

    seen_titles = "\n".join(f"- {v.get('title', '')}"
                            for v in list(seen.values())[-150:])
    # 选一条「没推过的」新料：模型选中已推过的事件，就剔除该候选、换一条重试
    raw_item, event, key, body = None, "", "", ""
    for _attempt in range(3):
        result = call_llm(channel, fresh, seen_titles)
        if result is None:
            maybe_alert("模型调用失败，请检查 LLM_API_KEY 是否还有余额、是否有效。",
                        "llm-fail", now, state, args.dry_run)
            return
        if not result.get("worth"):
            print("SKIP 模型判断没有值得推的")
            return
        pick = result.get("pick")
        cand = fresh[pick - 1] if isinstance(pick, int) and 1 <= pick <= len(fresh) else None
        if cand is None:
            print("SKIP pick 序号无效")
            return
        event = normalize_event(result.get("event") or "")
        key = f"evt:{event}" if event else stable_key(cand["title"], cand.get("source") or channel)
        if key in seen:
            print(f"  这条已推过，剔除换一条: {cand['title'][:40]}")
            fresh = [it for it in fresh if it is not cand]
            seen_titles += f"\n- {cand['title']}"
            if not fresh:
                print("SKIP 候选都推过了")
                return
            continue
        raw_item, body = cand, (result.get("body") or "").strip()
        break
    else:
        print("SKIP 连续 3 次都选到已推过的，本轮放弃")
        return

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
    print(f"\n推送结果: {resp}")
    if not push_ok(resp):
        print("FAIL 推送失败，不落库，下次重试")
        return

    seen[key] = {"title": raw_item["title"], "channel": channel,
                 "event": event, "at": now.isoformat(timespec="seconds")}
    save(SEEN, seen)

    state["counts"][channel] = state["counts"].get(channel, 0) + 1
    state["last_channel"] = channel
    state["last_push_at"] = now.isoformat(timespec="seconds")
    state["items"] = (state.get("items", []) + [{
        "channel": channel, "title": raw_item["title"], "key": key,
        "at": now.isoformat(timespec="seconds")}])[-100:]
    save(STATE, state)

    append_archive(channel, raw_item["title"], body, link, now)
    print("OK 已推送并落库（含 archive 沉淀）")


if __name__ == "__main__":
    main()
