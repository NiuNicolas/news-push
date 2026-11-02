# news-push

每小时抓一条热点，用大白话解读「你能拿它干什么」，推送到微信（PushPlus）。

## 目录

```
scripts/main.py              主脚本（纯标准库，无依赖）
.github/workflows/hourly-push.yml   每小时定时
state/state.json             当天栏目计数（自动提交）
state/seen.json              永久去重
```

## 一次性配置

1. 仓库 Settings → Secrets and variables → Actions → New repository secret，加三个：

| 名称 | 必填 | 说明 |
|---|---|---|
| `PUSHPLUS_TOKEN` | 是 | PushPlus 的 token |
| `LLM_API_KEY` | 是 | 模型 key，不填则不推送 |
| `LLM_BASE_URL` | 否 | 默认 `https://api.deepseek.com` |
| `LLM_MODEL` | 否 | 默认 `deepseek-chat` |

2. Actions 页面 → 选 `hourly-news-push` → Run workflow，手动跑一次验证。

## 运行规则

- 只在 UTC 00:00–15:00 触发，对应北京时间 08:00–23:00
- 每小时 1 条，同一栏目每天上限 3 条
- 模型判断没有值得推的，跳过不发
- 同一事件只推一次（`state/seen.json` 去重）

## 八个栏目

AI 信息差 / 钱眼 / 红头一句话 / 微博在吵什么 / 刷屏现场 / 隔岸观火 / 编制观察 / 吹牛弹药

## 本地调试

```bash
PUSHPLUS_TOKEN=x LLM_API_KEY=y python3 scripts/main.py --dry-run --force-hour 10
```

注意：macOS 若配了不通的代理，抓取会失败，先 `unset HTTP_PROXY HTTPS_PROXY`。
