"""Demo event generator for GameGuard pipeline."""
import json, time, random, uuid, urllib.request
from datetime import datetime, timezone

random.seed(42)
PLAYERS = [f"player_{i:02d}" for i in range(1, 11)]
CHEATER = "player_03"
NOW = datetime.now(timezone.utc)

def eid():
    return f"evt_{uuid.uuid4().hex[:16]}"

def base(et, player, t, p):
    return {
        "event_id": eid(), "event_type": et, "schema_version": 2,
        "player_id": player, "match_id": "match-demo-001",
        "event_time": t.isoformat(), "game_version": "1.4.2",
        "server_id": "sv-hanoi-01", "payload": p,
    }

def kill(t, p, cheater=False):
    if cheater:
        return base("combat", p, t, {"weapon":"awp","headshot":True,
            "distance":round(random.uniform(80,200),1),"damage":100.0,
            "outcome":"kill","attacker_id":p,
            "victim_id":random.choice([x for x in PLAYERS if x!=p])})
    return base("combat", p, t, {"weapon":random.choice(["ak47","m4a1","awp","mp5","glock"]),
        "headshot":random.random()<0.30,"distance":round(random.uniform(5,60),1),
        "damage":round(random.uniform(15,95),1),
        "outcome":random.choice(["hit","kill","miss","damage"]),
        "attacker_id":p,"victim_id":random.choice([x for x in PLAYERS if x!=p])})

def movement(t, p):
    return base("movement", p, t, {"position":{"x":random.uniform(0,1000),"y":random.uniform(0,1000),"z":0},
        "velocity":random.uniform(150,320),"map":random.choice(["de_dust2","mirage","inferno"])})

def session(t, p, sub="start"):
    return base("session", p, t, {"session_subtype":sub,"session_id":"demo-session-001",
        "platform":"PC","region":"ap-southeast"})

def system_evt(t):
    return base("system","system",t,{"severity":random.choice(["info","warning","error"]),
        "latency_ms":round(random.uniform(5,200),1),"client_version":"1.4.2"})

def report(t, who):
    return base("report",who,t,{"reporter_id":who,"reported_player_id":CHEATER,
        "reason":"suspicious_aim","match_id":"match-demo-001"})

all_events = []
for r in range(20):
    bt = NOW.timestamp() + r * 0.2
    for _ in range(5):
        t = datetime.fromtimestamp(bt + random.random()*0.15, tz=timezone.utc)
        all_events.append(kill(t, random.choice(PLAYERS)))
    for _ in range(25):
        t = datetime.fromtimestamp(bt + random.random()*0.15, tz=timezone.utc)
        all_events.append(movement(t, random.choice(PLAYERS)))
    for _ in range(4):
        t = datetime.fromtimestamp(bt + random.random()*0.15, tz=timezone.utc)
        all_events.append(kill(t, CHEATER, cheater=True))
    if r == 0:
        for p in PLAYERS:
            all_events.append(session(datetime.fromtimestamp(bt, tz=timezone.utc), p, "start"))
    for _ in range(2):
        t = datetime.fromtimestamp(bt + random.random()*0.15, tz=timezone.utc)
        all_events.append(system_evt(t))
    if r % 5 == 0:
        all_events.append(report(datetime.fromtimestamp(bt, tz=timezone.utc),
                                 random.choice([x for x in PLAYERS if x != CHEATER])))

print(f"-> Total: {len(all_events)}  Cheater: {sum(1 for e in all_events if e['player_id']==CHEATER)}")

start = time.time()
sent = 0; rejected = 0
BATCH = 10
for i in range(0, len(all_events), BATCH):
    chunk = all_events[i:i+BATCH]
    data = json.dumps({"events": chunk}).encode()
    req = urllib.request.Request("http://localhost:8000/api/v1/events/batch",
        data=data, headers={"Content-Type":"application/json"}, method="POST")
    try:
        with urllib.request.urlopen(req, timeout=15) as r:
            body = json.loads(r.read().decode())
            sent += body.get("accepted", 0)
            rejected += body.get("rejected", 0)
    except Exception as ex:
        rejected += len(chunk)
    time.sleep(0.05)

print(f"\nOK Sent={sent}  Rejected={rejected}  in {time.time()-start:.1f}s")
