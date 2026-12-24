import importlib.util, json, os, time
import http.server, threading

MOD = os.path.join(os.path.dirname(os.path.abspath(__file__)), "arc_rc_manager.py")
spec = importlib.util.spec_from_file_location("arc_rc_manager", MOD)
m = importlib.util.module_from_spec(spec)
spec.loader.exec_module(m)

sleeps = []
time.sleep = lambda s: sleeps.append(s)

RESULTS = []
def check(label, cond):
    RESULTS.append((label, bool(cond)))
    print(("PASS " if cond else "FAIL ") + label)

P = m.Policy()
REC = {"name": "testbox", "id": "/subscriptions/s/resourceGroups/rg1/providers/Microsoft.HybridCompute/machines/testbox",
       "resourceGroup": "rg1", "status": "Connected", "location": "eastus"}
KEY = REC["id"]
NOW = time.time()

def props(ps, **iv):
    p = {"provisioningState": ps}
    if iv:
        p["instanceView"] = iv
    return p

TERM = props("Succeeded", executionState="Succeeded", exitCode=0, output="VERDICT|testbox|OK", startTime="2026-12-06T18:00:00Z", endTime="2026-12-06T18:00:02Z")
CREATING = props("Creating")

class FakeArm:
    def __init__(self, seq=None, put_responses=None, list_value=None):
        self.seq = list(seq or [])
        self.put_responses = list(put_responses or [201])
        self.puts, self.deletes, self.gets, self.dead = [], [], [], set()
        self.list_value = list_value if list_value is not None else {"value": []}
        self.base = "FAKE"
        self.api = "2025-01-13"
        self.machine_rc = 200
        self.machine = {"name": "testbox", "id": KEY, "location": "eastus", "properties": {"status": "Connected", "agentVersion": "1.70"}}
    def rc_url(self, mid, name): return "RCURL/" + name
    def list_url(self, mid): return "LISTURL"
    def machine_url(self, mid): return "MURL" + mid
    def call(self, method, url, body=None, tries=5):
        if method == "put":
            self.puts.append(url)
            return (self.put_responses.pop(0) if self.put_responses else 201), "{}"
        if method == "delete":
            self.deletes.append(url); self.dead.add(url); return 200, "{}"
        self.gets.append(url)
        if url in self.dead: return 404, ""
        if url == "LISTURL": return 200, json.dumps(self.list_value)
        if url.startswith("MURL"): return self.machine_rc, json.dumps(self.machine)
        if self.seq:
            rc, pr = self.seq.pop(0)
            return rc, json.dumps({"name": "n", "properties": pr})
        return 200, json.dumps({"properties": {"provisioningState": "Succeeded",
            "instanceView": {"executionState": "Succeeded", "exitCode": 0, "output": "DEFAULT", "startTime": "2026-12-06T18:00:00Z"}}})

LEDGER = "/tmp/arc_mgr_test_ledger.json"
def fresh_ledger():
    if os.path.exists(LEDGER):
        os.remove(LEDGER)
    return m.Ledger(LEDGER, P)

check("classify: success -> TERMINAL", m.classify(TERM, NOW, P)[0] == "TERMINAL")
check("classify: failed exit with output -> SCRIPT_FAILED (was OK)",
      m.classify(props("Failed", executionState="Failed", exitCode=1, output="VERDICT|x|FAIL", startTime="2026-12-06T18:00:00Z"), NOW, P)[0] == "SCRIPT_FAILED")
check("classify: failed exit silent -> SCRIPT_FAILED (the false-OK case)",
      m.classify(props("Failed", executionState="Failed", exitCode=1, startTime="2026-12-06T18:00:00Z"), NOW, P)[0] == "SCRIPT_FAILED")
check("classify: succeeded ps but nonzero exit -> SCRIPT_FAILED",
      m.classify(props("Succeeded", executionState="Succeeded", exitCode=2, output="x", startTime="2026-12-06T18:00:00Z"), NOW, P)[0] == "SCRIPT_FAILED")
check("classify: strict DEGRADED (no startTime, Unknown, empty)",
      m.classify(props("Failed", executionState="Unknown"), NOW, P)[0] == "DEGRADED")
check("classify: Unknown exec but startTime present -> not DEGRADED",
      m.classify(props("Failed", executionState="Unknown", startTime="2026-12-06T18:00:00Z"), NOW, P)[0] == "SCRIPT_FAILED")
check("classify: TimedOut", m.classify(props("Failed", executionState="TimedOut", startTime="2026-12-06T18:00:00Z"), NOW, P)[0] == "SCRIPT_TIMEOUT")
check("classify: Deleting -> EXT_DELETE", m.classify(props("Deleting", executionState="Running", output="PARTIAL"), NOW, P)[0] == "EXT_DELETE")
check("classify: frozen startTime -> FROZEN",
      m.classify(props("Creating", executionState="Running", startTime="2020-01-01T00:00:00Z"), NOW, P)[0] == "FROZEN")
check("classify: fresh Creating -> POLL", m.classify(dict(CREATING), NOW, P)[0] == "POLL")
check("classify: stale Creating -> STARVE", m.classify(dict(CREATING), NOW - 2000, P)[0] == "STARVE")
check("classify: Succeeded with empty instanceView -> DEGRADED",
      m.classify(props("Succeeded"), NOW, P)[0] == "DEGRADED")

orig_arg = m.arg_query
try:
    m.arg_query = lambda q, subs: [] if q.startswith("name ==") else [{"name": "web10", "id": "id10", "resourceGroup": "rg", "status": "Connected", "location": "eastus"}]
    try:
        m.resolve("web1", ["s"])
        ok = False
    except SystemExit:
        ok = True
    check("resolve: web1 does not match web10", ok)
finally:
    m.arg_query = orig_arg

led = fresh_ledger()
arm_clean = FakeArm(list_value={"value": [{"name": "old1", "properties": {"provisioningState": "Succeeded"}}]})
existing, nonterm = m.arrival_cleanup(arm_clean, KEY, False, P, log=lambda s: None)
check("arrival cleanup: terminal leftover deleted once", len(arm_clean.deletes) == 1 and not nonterm)
sleeps.clear()

def q(*ps):
    return [(200, p) for p in ps]

def run(arm, ledger, log_lines):
    return m.run_lifecycle(arm, ledger, REC, "Write-Output hi", P, log=log_lines.append)

lines, led = [], fresh_ledger()
arm = FakeArm(seq=q(CREATING, CREATING, TERM))
snap = {}
def log_snap(s):
    lines.append(s)
    if s.startswith("RC|testbox|OK"):
        snap["lce"] = led.m(KEY)["last_cycle_end"]
        snap["cleanup_seen"] = any(x.startswith("CLEANUP|testbox|lifecycle") for x in lines)
o = m.run_lifecycle(arm, led, REC, "Write-Output hi", P, log=log_snap)
check("S1 success: outcome OK", o["outcome"] == "OK" and o["exit"] == 0 and o["verified"] == 1)
check("S1 success: single PUT, delete issued", len(arm.puts) == 1 and len(arm.deletes) == 1)
check("S1 ramp: sleeps 8 then 5s steps then verify 1s", sleeps[:3] == [8, 5, 5] and sleeps[3] == 1)
vpos = next(i for i, s in enumerate(lines) if s.startswith("RC|testbox|OK"))
cpos = next(i for i, s in enumerate(lines) if s.startswith("CLEANUP|testbox|lifecycle"))
check("S1 order: verdict logged before cleanup", vpos < cpos)
check("S1 order: cooldown clock started at verdict, cleanup not yet emitted",
      snap.get("lce", 0) > 0 and snap.get("cleanup_seen") is False)
check("S1 metrics: pickup and run recorded in result and ledger row",
      isinstance(o.get("pickup_s"), float) and o.get("run_s") == 2.0 and len(led.m(KEY)["cycles"][-1]) == 5 and o.get("put_s") == 0.0)

sleeps.clear(); lines.clear(); led = fresh_ledger()
arm = FakeArm(seq=q(props("Failed", executionState="Failed", exitCode=1, output="VERDICT|testbox|FAIL", startTime="2026-12-06T18:00:00Z")))
o = run(arm, led, lines)
check("S2 script failure: SCRIPT_FAILED outcome, exit surfaced",
      o["outcome"] == "SCRIPT_FAILED" and o["exit"] == 1)
check("S2 script failure: not wedged, retry allowed, cohort clean",
      not led.retry_blocked(KEY) and led.m(KEY)["wedge"] is False and led.d["cohorts"]["rg1"]["sig"] == 0)

sleeps.clear(); lines.clear(); led = fresh_ledger()
arm = FakeArm(seq=q(props("Failed", executionState="Unknown")))
o = run(arm, led, lines)
check("S3 degraded: DEGRADED outcome", o["outcome"] == "DEGRADED")
check("S3 degraded: wedge marked, retry blocked, cohort sig 1",
      led.retry_blocked(KEY) and led.m(KEY)["wedge"] is True and led.d["cohorts"]["rg1"]["sig"] == 1)

sleeps.clear(); lines.clear(); led = fresh_ledger()
arm = FakeArm(seq=[(404, {}), (404, {})])
o = run(arm, led, lines)
check("S4 gone: double 404 exits fast as GONE", o["outcome"] == "GONE" and sleeps[:2] == [8, 2])
check("S4 gone: not counted as handler wedge", not led.retry_blocked(KEY) and led.d["cohorts"]["rg1"]["sig"] == 0)

sleeps.clear(); lines.clear(); led = fresh_ledger()
arm = FakeArm(seq=q(props("Deleting", executionState="Running", output="PARTIAL_FINDING")))
o = run(arm, led, lines)
check("S5 external delete: EXT_DELETED with partial output harvested",
      o["outcome"] == "EXT_DELETED" and o["output"] == "PARTIAL_FINDING")

sleeps.clear(); lines.clear(); led = fresh_ledger()
led.begin_inflight(KEY, "RC1", NOW - 120)
arm = FakeArm(seq=q(props("Succeeded", executionState="Succeeded", exitCode=0, output="HARVESTED", startTime="2026-12-06T18:00:00Z")))
o = run(arm, led, lines)
check("S6 resume terminal: no re-PUT, output harvested, OK",
      len(arm.puts) == 0 and o["outcome"] == "OK" and o["output"] == "HARVESTED")
check("S6 resume terminal: arrival cleanup skipped (no LIST call)", "LISTURL" not in arm.gets)

sleeps.clear(); lines.clear(); led = fresh_ledger()
led.begin_inflight(KEY, "RC1", NOW - 60)
arm = FakeArm(seq=q(CREATING, CREATING, TERM))
o = run(arm, led, lines)
check("S7 resume pending: no re-PUT, poll continues to terminal",
      len(arm.puts) == 0 and o["outcome"] == "OK" and any(s.startswith("RESUME|testbox|RC1") for s in lines))

sleeps.clear(); lines.clear(); led = fresh_ledger()
arm = FakeArm(seq=q(TERM), put_responses=[409, 201])
o = run(arm, led, lines)
check("S8 409: re-PUT under new name", len(arm.puts) == 2 and arm.puts[0].endswith("/RC1") and arm.puts[1].endswith("/RC2") and o["outcome"] == "OK")

sleeps.clear(); lines.clear(); led = fresh_ledger()
arm = FakeArm(seq=q(TERM), put_responses=[403])
o = run(arm, led, lines)
check("S9 put fail: PUT_FAIL, inflight cleared",
      o["outcome"] == "PUT_FAIL" and led.m(KEY)["inflight"] is None)

sleeps.clear(); lines.clear(); led = fresh_ledger()
arm = FakeArm(seq=[], list_value={"value": [{"name": "OLD1", "properties": {"provisioningState": "Creating"}}]})
o = run(arm, led, lines)
check("S10 slot occupied: diverts without PUT", o["outcome"] == "DIVERT" and o["reason"] == "slot_occupied" and len(arm.puts) == 0)

led = fresh_ledger()
n = led.next_name(KEY, "x" * 40)
check("P1 prefix guard: 40-char prefix truncated, name stays under 36", len(n) <= 36 and n == "x" * 30 + "1")

class ScriptedHandler(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    resp = []
    def do_GET(self):
        st, b = ScriptedHandler.resp.pop(0) if ScriptedHandler.resp else (200, "OK")
        self.send_response(st)
        self.send_header("Content-Length", str(len(b)))
        self.end_headers()
        self.wfile.write(b.encode())
    def log_message(self, *a):
        pass

srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), ScriptedHandler)
threading.Thread(target=srv.serve_forever, daemon=True).start()
tarm = m.Arm(base="http://127.0.0.1:%d" % srv.server_address[1])
tarm.token = lambda: "T"
ScriptedHandler.resp = [(200, "A")]
rc1, b1 = tarm.call("get", tarm.base + "/x")
c1 = tarm._local.c
ScriptedHandler.resp = [(200, "B")]
rc2, b2 = tarm.call("get", tarm.base + "/y")
check("P2 keepalive: two 200s on one reused connection", rc1 == 200 and b1 == "A" and rc2 == 200 and b2 == "B" and tarm._local.c is c1)
ScriptedHandler.resp = [(429, "x"), (200, "C")]
n0 = len(sleeps)
rc3, b3 = tarm.call("get", tarm.base + "/z")
check("P2 retry: 429 backs off then 200", rc3 == 200 and b3 == "C" and 5 in sleeps[n0:])
ScriptedHandler.resp = [(401, "x"), (200, "D")]
rc4, b4 = tarm.call("get", tarm.base + "/w")
check("P2 retry: 401 clears token then 200", rc4 == 200 and b4 == "D")
ScriptedHandler.resp = [(500, "x"), (200, "E")]
rc5, b5 = tarm.call("get", tarm.base + "/v")
check("P2 retry: 5xx backs off then 200", rc5 == 200 and b5 == "E")
ScriptedHandler.resp = [(200, "F")]
tarm._local.c.sock.close()
rc6, b6 = tarm.call("get", tarm.base + "/u")
check("P2 stale connection: closed socket recreated transparently", rc6 == 200 and b6 == "F" and tarm._local.c is not c1)

orig_resolve = m.resolve
try:
    arg_calls = []
    def fake_resolve(n, s):
        arg_calls.append(n)
        return {"name": "testbox", "id": KEY, "resourceGroup": "rg1", "status": "Connected", "location": "eastus", "agentVersion": "9.9"}
    m.resolve = fake_resolve
    led = fresh_ledger()
    arm = FakeArm()
    r1 = m.fetch_rec(arm, led, "testbox", [])
    check("P2 fetch_rec cold: ARG resolve once, cached", arg_calls == ["testbox"] and led.resolve_get("testbox")["id"] == KEY)
    arm.machine = {"name": "testbox", "id": KEY, "location": "eastus", "properties": {"status": "Connected", "agentVersion": "1.70.03595"}}
    r2 = m.fetch_rec(arm, led, "testbox", [])
    check("P2 fetch_rec warm: direct machine GET, no ARG, fresh fields",
          arg_calls == ["testbox"] and r2["agentVersion"] == "1.70.03595" and r2["resourceGroup"] == "rg1" and r2["status"] == "Connected")
    arm.machine_rc = 404
    r3 = m.fetch_rec(arm, led, "testbox", [])
    check("P2 fetch_rec fallback: machine GET 404 re-resolves via ARG", arg_calls == ["testbox", "testbox"] and r3["agentVersion"] == "9.9")
finally:
    m.resolve = orig_resolve

import argparse, contextlib, io
led = fresh_ledger()
led.m(KEY)["cycles"] = [["RC1", "ok", time.time(), 48.2, 1.1], ["RC2", "ok", time.time(), 89.0, 0.9]]
led.save()
buf = io.StringIO()
with contextlib.redirect_stdout(buf):
    m.cmd_metrics(argparse.Namespace(ledger=LEDGER, workdir="."))
mo = buf.getvalue()
check("P3 metrics: fleet line with percentiles", "METRICS|fleet|cycles=2" in mo and "p50=48.2" in mo and "p90=89.0" in mo and "max=89.0" in mo)
check("P3 metrics: per-machine last pickup", "METRICS|testbox|cycles=2|last_pickup_s=89.0|last_run_s=0.9" in mo)
fresh_ledger()
buf = io.StringIO()
with contextlib.redirect_stdout(buf):
    m.cmd_metrics(argparse.Namespace(ledger=LEDGER, workdir="."))
check("P3 metrics: empty ledger reports none", "METRICS|none" in buf.getvalue())

fails = [l for l, ok in RESULTS if not ok]
print("\n%d checks, %d failed" % (len(RESULTS), len(fails)))
for f in fails:
    print("FAILED: " + f)
raise SystemExit(1 if fails else 0)
