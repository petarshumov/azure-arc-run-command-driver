import argparse, json, os, queue, re, subprocess, sys, threading, time
from datetime import datetime
import http.client, urllib.parse

BASE = "https://management.azure.com"
API = "2025-01-13"
DEFAULT_SUB = "<your-subscription-id>"
TERMINAL_PS = ("Succeeded", "Failed")

def logline(path, s):
    with open(path, "a") as f:
        f.write(time.strftime("%H:%M:%S ") + s + "\n")

def parse_ts(s):
    if not s:
        return None
    m = re.match(r"(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2})(\.\d+)?(Z|[+-]\d{2}:\d{2})?$", s)
    if not m:
        return None
    frac = ((m.group(2) or ".000000")[:7]).ljust(7, "0")
    off = m.group(3) or "Z"
    if off == "Z":
        off = "+00:00"
    try:
        return datetime.fromisoformat(m.group(1) + frac + off)
    except Exception:
        return None

class Policy:
    def __init__(self, **kw):
        self.cooldown_s = 60
        self.max_cycles = 0
        self.poll_s = 30
        self.wedge_s = 600
        self.starve_ext_s = 600
        self.verify_s = 180
        self.session_hours = 24
        self.timeout_s = 300
        self.api = API
        self.__dict__.update(kw)

class Arm:
    def __init__(self, api=API, base=BASE):
        self.api = api
        self.base = base
        self.tok = None
        self.t = 0.0
        self.lock = threading.Lock()
        self._local = threading.local()

    def _conn(self):
        c = getattr(self._local, "c", None)
        if c is None:
            host = urllib.parse.urlsplit(self.base).netloc
            cls = http.client.HTTPSConnection if self.base.startswith("https") else http.client.HTTPConnection
            c = cls(host, timeout=90)
            self._local.c = c
        return c

    def token(self):
        with self.lock:
            if self.tok is None or time.time() - self.t > 2700:
                r = subprocess.run(["az", "account", "get-access-token", "--resource", "https://management.azure.com", "--query", "accessToken", "-o", "tsv"], capture_output=True, text=True, timeout=90)
                if r.returncode:
                    raise RuntimeError("az token failed: " + (r.stderr or "")[:200])
                self.tok = r.stdout.strip()
                self.t = time.time()
            return self.tok

    def call(self, method, url, body=None, tries=5):
        last = (0, "no-attempt")
        u = urllib.parse.urlsplit(url)
        path = u.path + (("?" + u.query) if u.query else "")
        for attempt in range(tries):
            try:
                c = self._conn()
                headers = {"Authorization": "Bearer " + self.token()}
                data = None
                if body is not None:
                    headers["Content-Type"] = "application/json"
                    data = body.encode()
                c.request(method.upper(), path, body=data, headers=headers)
                r = c.getresponse()
                rc = r.status
                raw = r.read().decode(errors="replace")
            except (http.client.HTTPException, OSError) as e:
                self._local.c = None
                last = (0, str(e)[:200])
                time.sleep(min(5, 1 + attempt))
                continue
            if rc == 401:
                with self.lock:
                    self.tok = None
                last = (rc, raw[:400])
                continue
            if rc == 429 or rc >= 500:
                time.sleep(min(60, 5 * (attempt + 1)))
                last = (rc, raw[:400])
                continue
            return rc, raw
        return last

    def rc_url(self, mid, name):
        return self.base + mid + "/runCommands/" + name + "?api-version=" + self.api

    def list_url(self, mid):
        return self.base + mid + "/runCommands?api-version=" + self.api

    def machine_url(self, mid):
        return self.base + mid + "?api-version=" + self.api

class Ledger:
    def __init__(self, path, p):
        self.path = path
        self.p = p
        self.lock = threading.RLock()
        self.d = {"session_started": 0.0, "machines": {}, "cohorts": {}}
        try:
            with open(path, encoding="utf-8") as f:
                self.d = json.load(f)
        except FileNotFoundError:
            pass
        except Exception as e:
            raise SystemExit("ledger unreadable: %s: %s" % (path, e))
        self.d.setdefault("session_started", 0.0)
        self.d.setdefault("machines", {})
        self.d.setdefault("cohorts", {})
        self.d.setdefault("resolve_cache", {})

    def save(self):
        with self.lock:
            tmp = self.path + ".tmp"
            with open(tmp, "w") as f:
                json.dump(self.d, f, indent=1)
            os.replace(tmp, self.path)

    def m(self, key):
        with self.lock:
            return self.d["machines"].setdefault(key, {"cycles": [], "names_used": [], "wedge": False, "divert": "", "last_attempt": 0.0, "last_cycle_end": 0.0, "inflight": None})

    def session_current(self):
        with self.lock:
            st = self.d.get("session_started") or 0.0
            return st > 0 and time.time() - st < self.p.session_hours * 3600

    def new_session(self):
        with self.lock:
            self.d["session_started"] = time.time()
            for m in self.d["machines"].values():
                m["wedge"] = False
            for c in self.d["cohorts"].values():
                c["sig"] = 0
                c["wedged"] = False
            self.save()

    def cycles_this_session(self, key):
        with self.lock:
            st = self.d.get("session_started") or 0.0
            return sum(1 for c in self.m(key)["cycles"] if c[2] >= st)

    def at_cap(self, key):
        return self.p.max_cycles > 0 and self.cycles_this_session(key) >= self.p.max_cycles

    def cooldown_remaining(self, key):
        with self.lock:
            return max(0.0, self.m(key)["last_cycle_end"] + self.p.cooldown_s - time.time())

    def retry_blocked(self, key):
        with self.lock:
            m = self.m(key)
            return bool(m["wedge"]) and time.time() - m["last_attempt"] < 4 * 3600

    def next_name(self, key, prefix):
        with self.lock:
            m = self.m(key)
            if len(prefix) > 30:
                prefix = prefix[:30]
            n = 1
            while prefix + str(n) in m["names_used"]:
                n += 1
            return prefix + str(n)

    def resolve_get(self, name):
        with self.lock:
            return (self.d.get("resolve_cache") or {}).get(name)

    def resolve_put(self, name, rec):
        with self.lock:
            self.d.setdefault("resolve_cache", {})[name] = rec
            self.save()

    def reserve_name(self, key, name):
        with self.lock:
            m = self.m(key)
            if name not in m["names_used"]:
                m["names_used"].append(name)
            self.save()

    def begin_inflight(self, key, name, ts):
        with self.lock:
            self.m(key)["inflight"] = {"name": name, "ts": ts}
            self.save()

    def clear_inflight(self, key):
        with self.lock:
            self.m(key)["inflight"] = None
            self.save()

    def take_inflight(self, key):
        with self.lock:
            m = self.m(key)
            inf = m.get("inflight")
            m["inflight"] = None
            self.save()
            return inf

    def commit(self, key, name, outcome, ts=None, metrics=None):
        with self.lock:
            m = self.m(key)
            ts = ts or time.time()
            row = [name, outcome, ts]
            if metrics:
                row += list(metrics)
            m["cycles"].append(row)
            if name not in m["names_used"]:
                m["names_used"].append(name)
            m["last_cycle_end"] = ts
            m["last_attempt"] = ts
            m["inflight"] = None
            self.save()

    def divert_reason(self, key, reason):
        with self.lock:
            m = self.m(key)
            m["divert"] = reason
            m["last_attempt"] = time.time()
            self.save()

    def mark_wedge(self, key, reason="wedge"):
        with self.lock:
            m = self.m(key)
            m["wedge"] = True
            m["divert"] = reason
            m["last_attempt"] = time.time()
            self.save()

    def cohort_record(self, cohort, sig):
        if not cohort:
            return
        with self.lock:
            c = self.d["cohorts"].setdefault(cohort, {"sig": 0, "wedged": False})
            if sig:
                c["sig"] += 1
                c["wedged"] = c["wedged"] or c["sig"] >= 3
            else:
                c["sig"] = 0
            self.save()

    def cohort_wedged(self, cohort):
        with self.lock:
            c = self.d["cohorts"].get(cohort or "")
            return bool(c and c.get("wedged"))

def classify(props, put_ts, p):
    iv = props.get("instanceView") or {}
    ps = props.get("provisioningState") or "Unknown"
    now = time.time()
    if ps in TERMINAL_PS:
        ex = iv.get("executionState") or ""
        if ex == "TimedOut":
            return "SCRIPT_TIMEOUT", iv
        if ps == "Failed" and ex in ("", "Unknown") and not iv.get("startTime") and not (iv.get("output") or "").strip() and not (iv.get("error") or "").strip():
            return "DEGRADED", iv
        if ps == "Failed" or ex == "Failed" or (iv.get("exitCode") or 0) != 0:
            return "SCRIPT_FAILED", iv
        if ps == "Succeeded" and not ((ex == "Succeeded" and iv.get("exitCode") in (0, "0")) or iv.get("startTime")):
            return "DEGRADED", iv
        return "TERMINAL", iv
    if ps == "Deleting":
        return "EXT_DELETE", iv
    st = parse_ts(iv.get("startTime"))
    if st is None:
        if now - put_ts > p.wedge_s:
            return "STARVE", iv
        return "POLL", iv
    if now - st.timestamp() > p.timeout_s + 600:
        return "FROZEN", iv
    return "POLL", iv

def poll(arm, mid, name, put_ts, p):
    url = arm.rc_url(mid, name)
    deadline = time.time() + max(1500, p.timeout_s + 900)
    starve_ts = None
    iv = {}
    i = 0
    while time.time() < deadline:
        time.sleep(8 if i == 0 else min(p.poll_s, 5 + 5 * ((i - 1) // 5)))
        i += 1
        rc, body = arm.call("get", url)
        if rc == 404:
            time.sleep(2)
            rc, body = arm.call("get", url)
            if rc == 404:
                return "GONE", {}, iv
        if rc != 200:
            continue
        try:
            props = json.loads(body).get("properties") or {}
        except Exception:
            continue
        sig, iv = classify(props, put_ts, p)
        if sig in ("TERMINAL", "DEGRADED", "SCRIPT_TIMEOUT", "SCRIPT_FAILED", "FROZEN", "EXT_DELETE"):
            return sig, props, iv
        if sig == "STARVE":
            if starve_ts is None:
                starve_ts = time.time()
                deadline += p.starve_ext_s
            elif time.time() - starve_ts > p.starve_ext_s:
                return "WEDGE", props, iv
    return "POLL_EXPIRED", {}, iv

def delete_verify(arm, mid, name, was_nonterminal, p):
    url = arm.rc_url(mid, name)
    arm.call("delete", url)
    deadline = time.time() + p.verify_s
    second = False
    delay = 1
    while time.time() < deadline:
        time.sleep(delay)
        delay = min(15, delay * 2)
        rc, body = arm.call("get", url)
        if rc == 404:
            return True
        if rc != 200:
            continue
        try:
            props = json.loads(body).get("properties") or {}
        except Exception:
            continue
        ps = props.get("provisioningState")
        if was_nonterminal and ps in TERMINAL_PS and not second:
            arm.call("delete", url)
            second = True
    return False

def arrival_cleanup(arm, mid, clean_all, p, log=print):
    rc, body = arm.call("get", arm.list_url(mid))
    if rc != 200:
        return None, []
    try:
        items = json.loads(body).get("value") or []
    except Exception:
        return None, []
    existing = []
    nonterm = []
    for it in items:
        nm = it.get("name") or ""
        props = it.get("properties") or {}
        ps = props.get("provisioningState") or "?"
        existing.append([nm, ps])
        if ps in TERMINAL_PS:
            ok = delete_verify(arm, mid, nm, False, p)
            log("CLEANUP|%s|terminal|%s|verified=%d" % (nm, ps, 1 if ok else 0))
            if not ok:
                nonterm.append([nm, ps])
        elif clean_all:
            ok = delete_verify(arm, mid, nm, True, p)
            log("CLEANUP|%s|nonterminal|%s|verified=%d" % (nm, ps, 1 if ok else 0))
            if not ok:
                nonterm.append([nm, ps])
        else:
            nonterm.append([nm, ps])
    return existing, nonterm

def run_lifecycle(arm, ledger, rec, script, p, prefix="RC", clean_all=False, log=print, secrets=None):
    name = rec["name"]
    mid = rec["id"]
    key = mid
    cohort = rec.get("resourceGroup") or "?"
    out = {"machine": name, "ts": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())}

    def divert(reason):
        out["outcome"] = "DIVERT"
        out["reason"] = reason
        ledger.divert_reason(key, reason)
        log("RC|%s|DIVERT|%s" % (name, reason))
        return out

    if rec.get("status") and rec["status"] != "Connected":
        return divert("disconnected")
    if ledger.cohort_wedged(cohort):
        return divert("cohort")
    if ledger.retry_blocked(key):
        return divert("no_same_session_retry")
    if ledger.at_cap(key):
        return divert("at_cap")
    cd = ledger.cooldown_remaining(key)
    if cd > 0:
        log("COOLDOWN|%s|%ds" % (name, int(cd)))
        time.sleep(cd)
    cname = None
    put_ts = time.time()
    sig = None
    props = {}
    iv = {}
    inflight = ledger.take_inflight(key)
    if inflight and inflight.get("name"):
        rc, body = arm.call("get", arm.rc_url(mid, inflight["name"]))
        if rc == 200:
            cname = inflight["name"]
            put_ts = inflight.get("ts") or put_ts
            try:
                props = json.loads(body).get("properties") or {}
            except Exception:
                props = {}
            sig, iv = classify(props, put_ts, p)
            log("RESUME|%s|%s|%s" % (name, cname, sig))
            ledger.begin_inflight(key, cname, put_ts)
            if sig in ("POLL", "STARVE"):
                sig = None
    if cname is None:
        existing, nonterm = arrival_cleanup(arm, mid, clean_all, p, log=log)
        if existing is None:
            return divert("list_failed")
        if nonterm:
            out["existing"] = existing
            return divert("slot_occupied")
    if sig is None and cname is None:
        cname = ledger.next_name(key, prefix)
        props = {"source": {"script": script}, "timeoutInSeconds": p.timeout_s, "asyncExecution": True}
        if secrets:
            props["protectedParameters"] = [{"name": n, "value": v} for n, v in secrets]
        body = json.dumps({"location": rec.get("location", "eastus"), "properties": props})
        put_ts = time.time()
        ledger.begin_inflight(key, cname, put_ts)
        t_put = time.time()
        rc, resp = arm.call("put", arm.rc_url(mid, cname), body)
        if rc == 409:
            ledger.reserve_name(key, cname)
            cname = ledger.next_name(key, prefix)
            ledger.begin_inflight(key, cname, put_ts)
            rc, resp = arm.call("put", arm.rc_url(mid, cname), body)
        out["put_s"] = round(time.time() - t_put, 1)
        if rc not in (200, 201, 202):
            ledger.commit(key, cname, "put_fail", ts=put_ts)
            out["outcome"] = "PUT_FAIL"
            out["rc"] = rc
            out["detail"] = (resp or "")[-300:]
            ledger.divert_reason(key, "put_fail")
            log("RC|%s|PUT_FAIL|%s %s" % (name, rc, out["detail"][:120]))
            return out
    if sig is None:
        sig, props, iv = poll(arm, mid, cname, put_ts, p)
    out["name"] = cname
    out["sig"] = sig
    out["exec"] = iv.get("executionState")
    out["exit"] = iv.get("exitCode")
    out["output"] = (iv.get("output") or "")[-3500:]
    if iv.get("error"):
        out["error"] = str(iv.get("error"))[-400:]
    for _, sv in (secrets or []):
        sv = str(sv)
        if len(sv) >= 4:
            out["output"] = out["output"].replace(sv, "***")
            if "error" in out:
                out["error"] = out["error"].replace(sv, "***")
    st = parse_ts(iv.get("startTime"))
    et = parse_ts(iv.get("endTime"))
    metrics = None
    if st:
        metrics = [round(st.timestamp() - put_ts, 1), round(et.timestamp() - st.timestamp(), 1) if et else None]
        out["pickup_s"] = metrics[0]
        out["run_s"] = metrics[1]
    verdict = {"TERMINAL": "OK", "DEGRADED": "DEGRADED", "SCRIPT_TIMEOUT": "SCRIPT_TIMEOUT", "SCRIPT_FAILED": "SCRIPT_FAILED", "FROZEN": "FROZEN", "WEDGE": "WEDGE", "POLL_EXPIRED": "POLL_EXPIRED", "EXT_DELETE": "EXT_DELETED", "GONE": "GONE"}[sig]
    if sig == "TERMINAL":
        ledger.commit(key, cname, "ok", metrics=metrics)
        ledger.cohort_record(cohort, False)
    elif sig in ("SCRIPT_FAILED", "SCRIPT_TIMEOUT", "FROZEN", "EXT_DELETE", "GONE"):
        ledger.commit(key, cname, sig.lower(), metrics=metrics)
        ledger.cohort_record(cohort, False)
    else:
        ledger.mark_wedge(key, sig.lower())
        ledger.cohort_record(cohort, True)
    out["outcome"] = verdict
    extra = (" pickup=%s run=%s" % (metrics[0], metrics[1])) if metrics else ""
    if out.get("put_s") is not None:
        extra += " put=%s" % out["put_s"]
    log("RC|%s|%s|name=%s exit=%s exec=%s%s" % (name, verdict, cname, out["exit"], out["exec"], extra))
    was_non = sig in ("WEDGE", "POLL_EXPIRED", "FROZEN", "DEGRADED", "EXT_DELETE", "GONE")
    out["verified"] = 1 if delete_verify(arm, mid, cname, was_non, p) else 0
    log("CLEANUP|%s|lifecycle|verified=%d" % (name, out["verified"]))
    return out

def arg_query(where, subs):
    q = ("Resources | where type == 'microsoft.hybridcompute/machines' | where " + where +
         " | project name, id, location, resourceGroup, subscriptionId, status = tostring(properties.status), agentVersion = tostring(properties.agentVersion)")
    cmd = ["az", "graph", "query", "-q", q, "-o", "json", "--first", "1000", "--subscriptions"] + subs
    r = subprocess.run(cmd, capture_output=True, text=True, timeout=120)
    if r.returncode:
        raise RuntimeError("arg failed: " + (r.stderr or "")[:300])
    return (json.loads(r.stdout or "{}").get("data") or [])

def resolve(name, subs):
    safe = name.strip().replace("'", "")
    if not safe or safe == ".":
        raise SystemExit("resolve failed: empty machine name")
    hits = arg_query("name == '%s'" % safe, subs)
    if not hits:
        label = safe.split(".")[0]
        if not label:
            raise SystemExit("resolve failed: empty machine label")
        hits = [h for h in arg_query("name contains '%s'" % label, subs)
                if h.get("name") == label or h.get("name", "").startswith(label + ".")]
    if len(hits) == 1:
        return hits[0]
    raise SystemExit("resolve failed for %s: %d candidates: %s" % (name, len(hits), ", ".join(h["name"] for h in hits[:8])))

def fetch_rec(arm, ledger, name, subs):
    rec = ledger.resolve_get(name)
    if rec and rec.get("id"):
        rc, body = arm.call("get", arm.machine_url(rec["id"]))
        if rc == 200:
            try:
                p = json.loads(body)
                rid = p.get("id") or rec["id"]
                rg = rec.get("resourceGroup") or ""
                if "/resourceGroups/" in rid:
                    rg = rid.split("/resourceGroups/")[1].split("/")[0]
                fresh = {"name": p.get("name") or rec.get("name"), "id": rid,
                         "location": p.get("location") or rec.get("location"), "resourceGroup": rg,
                         "status": (p.get("properties") or {}).get("status") or "?",
                         "agentVersion": (p.get("properties") or {}).get("agentVersion") or rec.get("agentVersion")}
                ledger.resolve_put(name, fresh)
                return fresh
            except Exception:
                pass
    rec = resolve(name, subs)
    ledger.resolve_put(name, rec)
    return rec

def cmd_status(a):
    subs = a.subs.split(",") if a.subs else [DEFAULT_SUB]
    arm = Arm()
    os.makedirs(a.workdir, exist_ok=True)
    ledger = Ledger(a.ledger or os.path.join(a.workdir, "arc_budget_ledger.json"), Policy())
    rec = fetch_rec(arm, ledger, a.machine, subs)
    rc, body = arm.call("get", arm.list_url(rec["id"]))
    cmds = []
    if rc == 200:
        try:
            cmds = [[i.get("name"), (i.get("properties") or {}).get("provisioningState"), ((i.get("properties") or {}).get("instanceView") or {}).get("executionState")] for i in (json.loads(body).get("value") or [])]
        except Exception:
            pass
    print("MACHINE|" + json.dumps({k: rec.get(k) for k in ("name", "id", "location", "status", "agentVersion")}))
    print("RUNCOMMANDS|" + json.dumps(cmds))
    ledger = Ledger(a.ledger or os.path.join(a.workdir, "arc_budget_ledger.json"), Policy())
    m = ledger.m(rec["id"])
    print("LEDGER|" + json.dumps({"cycles_this_session": ledger.cycles_this_session(rec["id"]), "names_used": m["names_used"][-10:], "wedge": m["wedge"], "last_divert": m["divert"], "last_cycle_end": m["last_cycle_end"], "inflight": m.get("inflight"), "session_current": ledger.session_current()}))

def cmd_run(a):
    p = Policy(timeout_s=a.timeout, max_cycles=a.max_cycles)
    arm = Arm()
    os.makedirs(a.workdir, exist_ok=True)
    ledger = Ledger(a.ledger or os.path.join(a.workdir, "arc_budget_ledger.json"), p)
    if a.fresh or not ledger.session_current():
        ledger.new_session()
    subs = a.subs.split(",") if a.subs else [DEFAULT_SUB]
    rec = fetch_rec(arm, ledger, a.machine, subs)
    if a.dry:
        print("MACHINE|" + json.dumps({k: rec.get(k) for k in ("name", "id", "location", "status", "agentVersion")}))
        rc, body = arm.call("get", arm.list_url(rec["id"]))
        items = []
        if rc == 200:
            try:
                items = [[i.get("name"), (i.get("properties") or {}).get("provisioningState")] for i in (json.loads(body).get("value") or [])]
            except Exception:
                pass
        print("WOULD_CLEAN|" + json.dumps(items))
        cap = "%d" % p.max_cycles if p.max_cycles else "unlimited"
        print("BUDGET|cycles=%d/%s cooldown=%ds retry_blocked=%s cohort_wedged=%s" % (ledger.cycles_this_session(rec["id"]), cap, int(ledger.cooldown_remaining(rec["id"])), ledger.retry_blocked(rec["id"]), ledger.cohort_wedged(rec.get("resourceGroup"))))
        return
    if not a.script:
        raise SystemExit("--script required")
    script = open(a.script).read()
    out = run_lifecycle(arm, ledger, rec, script, p, prefix=a.prefix, clean_all=a.clean_all, secrets=[tuple(s.split("=", 1)) for s in a.secret])
    if out.get("output"):
        print("--- output tail ---")
        print(out["output"])

def cmd_fleet(a):
    p = Policy(timeout_s=a.timeout, max_cycles=a.max_cycles)
    arm = Arm()
    os.makedirs(a.workdir, exist_ok=True)
    ledger = Ledger(a.ledger or os.path.join(a.workdir, "arc_budget_ledger.json"), p)
    if a.fresh or not ledger.session_current():
        ledger.new_session()
    with open(a.targets, encoding="utf-8") as f:
        raw = json.load(f)
    recs = raw.get("data") if isinstance(raw, dict) and "data" in raw else raw
    recs = [r for r in recs if r.get("id")]
    unique = []
    seen = set()
    for r in recs:
        if r["id"] in seen:
            continue
        seen.add(r["id"])
        unique.append(r)
    recs = unique
    if a.limit:
        recs = recs[:a.limit]
    if not recs:
        raise SystemExit("no targets")
    if a.parallel < 1:
        raise SystemExit("--parallel must be >= 1")
    with open(a.script, encoding="utf-8") as f:
        script = f.read()
    runlog = os.path.join(a.workdir, "run.log")
    rpath = os.path.join(a.workdir, "results.json")
    results = {}
    lock = threading.Lock()

    def save():
        with lock:
            tmp = rpath + ".tmp"
            with open(tmp, "w") as f:
                json.dump(results, f, indent=1)
            os.replace(tmp, rpath)

    q = queue.Queue()
    for r in recs:
        q.put(r)

    def worker():
        while True:
            try:
                r = q.get_nowait()
            except queue.Empty:
                return
            try:
                o = run_lifecycle(arm, ledger, r, script, p, prefix=a.prefix, clean_all=a.clean_all, log=lambda s: logline(runlog, s), secrets=[tuple(s.split("=", 1)) for s in a.secret])
            except Exception as e:
                o = {"machine": r["name"], "outcome": "ERROR", "detail": str(e)[:200]}
            with lock:
                results[r["id"]] = o
                done = len(results)
            save()
            logline(runlog, "PROGRESS %d/%d" % (done, len(recs)))

    ths = [threading.Thread(target=worker) for _ in range(min(a.parallel, len(recs)))]
    for t in ths:
        t.start()
    for t in ths:
        t.join()
    print("done %d of %d details: %s" % (len(results), len(recs), rpath))

def cmd_cleanup(a):
    subs = a.subs.split(",") if a.subs else [DEFAULT_SUB]
    arm = Arm()
    os.makedirs(a.workdir, exist_ok=True)
    ledger = Ledger(a.ledger or os.path.join(a.workdir, "arc_budget_ledger.json"), Policy())
    rec = fetch_rec(arm, ledger, a.machine, subs)
    p = Policy()
    existing, nonterm = arrival_cleanup(arm, rec["id"], a.force_nonterminal, p, log=print)
    print("REMAINING_NONTERMINAL|" + json.dumps(nonterm))

def cmd_metrics(a):
    ledger = Ledger(a.ledger or os.path.join(a.workdir, "arc_budget_ledger.json"), Policy())
    rows = []
    runs = []
    per = {}
    for key, mm in ledger.d.get("machines", {}).items():
        name = key.rstrip("/").split("/")[-1]
        for c in mm.get("cycles", []):
            if len(c) >= 5 and isinstance(c[3], (int, float)):
                rows.append(c[3])
                per.setdefault(name, []).append((c[3], c[4]))
                if isinstance(c[4], (int, float)):
                    runs.append(c[4])
    if not rows:
        print("METRICS|none|no instrumented cycles (runs since v1.14.0 record pickup)")
        return
    def pct(v, p):
        v = sorted(v)
        return v[min(len(v) - 1, int(round(p / 100.0 * (len(v) - 1))))]
    print("METRICS|fleet|cycles=%d|pickup_s p50=%s p90=%s max=%s" % (len(rows), pct(rows, 50), pct(rows, 90), max(rows)))
    if runs:
        print("METRICS|fleet|run_s p50=%s p90=%s max=%s" % (pct(runs, 50), pct(runs, 90), max(runs)))
    for name, cs in sorted(per.items()):
        print("METRICS|%s|cycles=%d|last_pickup_s=%s|last_run_s=%s" % (name, len(cs), cs[-1][0], cs[-1][1]))

def main():
    ap = argparse.ArgumentParser(prog="arc_rc_manager.py", description="Hardened Azure Arc Run Command manager: budget ledger, lifecycle state machine, cohort wedge supervision.")
    ap.add_argument("--workdir", default=".")
    ap.add_argument("--ledger", default=None)
    ap.add_argument("--subs", default=None, help="comma-separated subscription ids for ARG resolution")
    sub = ap.add_subparsers(dest="cmd", required=True)
    s1 = sub.add_parser("status")
    s1.add_argument("machine")
    s2 = sub.add_parser("run")
    s2.add_argument("machine")
    s2.add_argument("--script")
    s2.add_argument("--timeout", type=int, default=300)
    s2.add_argument("--prefix", default="RC", help="name prefix; truncated to 30 chars (Linux 36-char run-command cap)")
    s2.add_argument("--max-cycles", type=int, default=0, help="optional session budget; 0 = unlimited")
    s2.add_argument("--dry", action="store_true")
    s2.add_argument("--fresh", action="store_true")
    s2.add_argument("--clean-all", action="store_true")
    s2.add_argument("--secret", action="append", default=[], help="protectedParameter NAME=VALUE, repeatable")
    s3 = sub.add_parser("fleet")
    s3.add_argument("--targets", required=True)
    s3.add_argument("--script", required=True)
    s3.add_argument("--parallel", type=int, default=30)
    s3.add_argument("--limit", type=int, default=0)
    s3.add_argument("--timeout", type=int, default=300)
    s3.add_argument("--prefix", default="RC", help="name prefix; truncated to 30 chars (Linux 36-char run-command cap)")
    s3.add_argument("--max-cycles", type=int, default=0, help="optional per-machine session budget; 0 = unlimited")
    s3.add_argument("--fresh", action="store_true")
    s3.add_argument("--clean-all", action="store_true")
    s3.add_argument("--secret", action="append", default=[], help="protectedParameter NAME=VALUE, repeatable")
    s4 = sub.add_parser("cleanup")
    s4.add_argument("machine")
    s4.add_argument("--force-nonterminal", action="store_true", help="also delete commands that are not in a terminal state")
    s5 = sub.add_parser("metrics")
    a = ap.parse_args()
    {"status": cmd_status, "run": cmd_run, "fleet": cmd_fleet, "cleanup": cmd_cleanup, "metrics": cmd_metrics}[a.cmd](a)

if __name__ == "__main__":
    main()
