# -*- coding: utf-8 -*-
"""Daily read-only health digest for the Sino Venus mail bridge.

Runs two ways from ONE file:
  - In GitHub Actions (GITHUB_REPOSITORY set): direct API, prints digest and
    emails it to alex@ when SMTP_PASS is present.
  - Locally (WorkBuddy automation): reads .gh_pat + local proxy, prints digest.

It is STRICTLY read-only: never writes ledger / Secrets / pool / schedule,
never cancels runs, never sends to customers. Only reads repo + Actions state.
"""
import os, json, base64, datetime, urllib.request, time, sys
from collections import Counter

REPO = os.environ.get("GITHUB_REPOSITORY") or "usaimaker/sinovenus-mail-bridge"
CLOUD = bool(os.environ.get("GITHUB_REPOSITORY"))
BJT = datetime.timezone(datetime.timedelta(hours=8))
CAP = 20


def now():
    return datetime.datetime.now(BJT)


def get_token():
    t = os.environ.get("PAT_TOKEN") or os.environ.get("GITHUB_TOKEN") or ""
    if t:
        return t
    if not CLOUD:
        try:
            return open("D:/wa_b2b_data/.gh_pat").read().strip()
        except Exception:
            pass
    return t


TOKEN = get_token()
if CLOUD:
    OPENER = urllib.request.build_opener()
else:
    _px = urllib.request.ProxyHandler({
        "http": "http://127.0.0.1:10808", "https": "http://127.0.0.1:10808"})
    OPENER = urllib.request.build_opener(_px)


def api(path, tries=3):
    last = None
    for i in range(tries):
        try:
            req = urllib.request.Request(
                "https://api.github.com" + path,
                headers={"Authorization": "Bearer " + TOKEN,
                         "Accept": "application/vnd.github+json",
                         "User-Agent": "autoreport"})
            with OPENER.open(req, timeout=25) as r:
                return json.loads(r.read().decode())
        except Exception as e:
            last = e
            time.sleep(1 + i)
    raise last


def getfile(path):
    o = api("/repos/%s/contents/%s" % (REPO, path))
    txt = base64.b64decode(o["content"]).decode("utf-8", "replace")
    return txt, o.get("sha", "")[:10]


def ok(x):
    return "[OK]" if x else "[!!]"


def build():
    line = []
    add = line.append
    alarm = []

    add("=" * 46)
    add("  SinoVenus 邮件桥 - 自动体检报告")
    add("  " + now().strftime("%Y-%m-%d %H:%M BJT"))
    add("=" * 46)

    # --- workflows + runs ---
    wf_total = wf_active = None
    try:
        wfs = api("/repos/%s/actions/workflows?per_page=100" % REPO)["workflows"]
        wf_total = len(wfs)
        wf_active = sum(1 for w in wfs if w.get("state") == "active")
    except Exception as e:
        alarm.append("无法读取 workflow 列表: %s" % type(e).__name__)

    runs = []
    try:
        runs = api("/repos/%s/actions/runs?per_page=100" % REPO)["workflow_runs"]
        concl = Counter(str(r.get("conclusion")) for r in runs)
        fails = [r for r in runs if r.get("conclusion") == "failure"]
        add("")
        add("[工作流] %s %d/%d active" % (ok(wf_active == wf_total), wf_active or 0, wf_total or 0))
        add("  近100次: " + " / ".join("%s %d" % (k, v) for k, v in concl.most_common()))
        if fails:
            add("  失败 %d 次:" % len(fails))
            for r in fails[:4]:
                add("    - %s %s #%s" % (r.get("created_at", "")[:16], r.get("name", ""), r.get("id")))
            alarm.append("近100次运行有 %d 次失败" % len(fails))
        latest = {}
        for r in runs:
            latest.setdefault(r.get("name"), r)
        add("  各任务最新:")
        for k in sorted(latest):
            r = latest[k]
            add("    %-20s %s %s" % ((k or "")[:20], (r.get("created_at") or "")[:16], r.get("conclusion")))
    except Exception as e:
        alarm.append("无法读取 Actions runs: %s" % type(e).__name__)

    # --- ledger ---
    ledger = None
    try:
        ledger, lsha = getfile("ledger.json")
        ledger = json.loads(ledger)
    except Exception as e:
        alarm.append("无法读取账本: %s" % type(e).__name__)
    if ledger:
        sent = len(ledger.get("sent_ids", []) or [])
        daily = ledger.get("daily", {}) or {}
        bounced = len(ledger.get("bounced", []) or [])
        rw = ledger.get("runway", {}) or {}
        add("")
        add("[账本] sha %s   已联系 %d   退信黑名单 %d" % (lsha, sent, bounced))
        add("  最近发送量 (目标 >=%d/工作日):" % CAP)
        for d in sorted(daily)[-7:]:
            n = daily[d]
            flag = "OK" if n >= CAP else ("--" if n == 0 else "!!")
            add("    %s  %2d  [%s]" % (d, n, flag))
        add("  runway: %s 工作日 / %s 条 / 末日 %s" %
            (rw.get("days"), rw.get("left"), rw.get("last_day")))
        if isinstance(rw.get("days"), int) and rw["days"] < 5:
            alarm.append("runway 仅剩 %s 工作日" % rw["days"])

    # --- audit / health state ---
    try:
        a, _ = getfile("audit_state.json")
        a = json.loads(a)
        findings = a.get("findings", []) or []
        bad = [f for f in findings if str(f.get("level", "")).upper() in ("VIOLATION", "RISK", "CRITICAL")]
        add("")
        add("[合规审计] %s %d PASS / findings=%d" %
            (ok(not bad), a.get("passes", 0), len(findings)))
        add("  最后运行 %s (deep=%s)" % (a.get("last_run"), a.get("last_deep")))
        if bad:
            alarm.append("合规审计有 %d 条违规/风险" % len(bad))
            for f in bad[:4]:
                add("    !! %s x%s" % (f.get("code"), f.get("count")))
    except Exception as e:
        add("  (审计状态读取失败: %s)" % type(e).__name__)

    try:
        h, _ = getfile("health_state.json")
        h = json.loads(h)
        today = now().date().isoformat()
        fresh = [k for k, v in h.items() if v == today]
        add("[健康体检] %s 未闭环告警 %d" % (ok(not fresh), len(fresh)))
        if fresh:
            alarm.append("健康体检有未闭环告警: " + ", ".join(fresh[:4]))
    except Exception:
        add("[健康体检] 无告警记录")

    # --- secrets + corpus ---
    try:
        sec = api("/repos/%s/actions/secrets?per_page=100" % REPO)["secrets"]
        names = sorted(int(x["name"].rsplit("_", 1)[1]) for x in sec
                       if x["name"].startswith("SCHEDULE_B64_")
                       and x["name"].rsplit("_", 1)[1].isdigit())
        good = names == list(range(1, max(names) + 1)) if names else False
        add("")
        add("[Secret] %s 排程分片 %s" % (ok(good), names))
        if not good:
            alarm.append("Secret 排程分片不完整: %s" % names)
    except Exception as e:
        alarm.append("无法读取 Secret 列表: %s" % type(e).__name__)

    try:
        tree = api("/repos/%s/git/trees/main?recursive=1" % REPO)["tree"]
        sizes = {x["path"]: x.get("size") for x in tree}
        add("[语料] domains %s / pool %s / mined %s" %
            (sizes.get("domains.b64"), sizes.get("pool.b64"), sizes.get("mined.b64")))
    except Exception:
        pass

    # --- live sender chain ---
    try:
        live = [r for r in runs if r.get("name") == "mail-bridge"
                and r.get("status") == "in_progress"]
        add("[主链] %s %s" % (ok(bool(live)), "运行中" if live else "无活跃 run"))
        if not live:
            alarm.append("没有活跃的 mail-bridge 发送链")
    except Exception:
        pass

    # --- verdict ---
    add("")
    add("=" * 46)
    if alarm:
        add("  [!!] 需要关注: %d 项" % len(alarm))
        for x in alarm:
            add("   - " + x)
    else:
        add("  [OK] 全绿 - 无需任何操作")
    add("=" * 46)
    return "\n".join(line), alarm


def send_mail(body, alarm):
    pwd = os.environ.get("SMTP_PASS", "")
    if not pwd:
        print("\n(local mode: mail skipped, no SMTP_PASS)")
        return
    import smtplib, ssl, email.utils as eu
    user = "jesse@sinovenusltd.com"
    to = "alex@sinovenusltd.com"
    tag = "!!" if alarm else "OK"
    subj = "[SinoVenus][DailyReport] %s %s" % (tag, now().strftime("%m-%d"))
    msg = (f"From: {user}\r\nTo: {to}\r\nSubject: {subj}\r\n"
           f"Date: {eu.format_datetime(now())}\r\n"
           f"Content-Type: text/plain; charset=utf-8\r\n\r\n{body}\r\n").encode("utf-8")
    ctx = ssl.create_default_context()
    ctx.check_hostname = False
    ctx.verify_mode = ssl.CERT_NONE
    s = smtplib.SMTP_SSL("smtp.exmail.qq.com", 465, context=ctx, timeout=45)
    try:
        s.login(user, pwd)
        s.sendmail(user, [to], msg)
    finally:
        try:
            s.quit()
        except Exception:
            pass
    print("REPORT EMAIL SENT ->", to)


if __name__ == "__main__":
    body, alarm = build()
    print(body)
    if os.environ.get("DRY_RUN") == "1":
        print("\n(DRY RUN: no email)")
    else:
        send_mail(body, alarm)
    sys.exit(0)
