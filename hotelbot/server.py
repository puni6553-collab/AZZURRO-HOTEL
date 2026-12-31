"""FastAPI control server: live dashboard + manual override endpoints."""
from __future__ import annotations

import html
from typing import Any

from fastapi import FastAPI, HTTPException
from fastapi.responses import HTMLResponse, JSONResponse
from pydantic import BaseModel, Field

if __package__:
    from .engine import Engine
else:                       # python server.py
    from engine import Engine

DASHBOARD = """<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8"/>
<meta name="viewport" content="width=device-width, initial-scale=1"/>
<title>Azzurro Hotel — Live Control</title>
<style>
  :root{--bg:#0d1117;--panel:#161b22;--line:#30363d;--txt:#e6edf3;--dim:#8b949e;
        --ok:#3fb950;--warn:#d29922;--bad:#f85149;--acc:#58a6ff;}
  *{box-sizing:border-box}
  body{margin:0;background:var(--bg);color:var(--txt);
       font:13px/1.45 ui-monospace,SFMono-Regular,Menlo,Consolas,monospace}
  header{display:flex;gap:18px;align-items:center;padding:12px 18px;
         background:var(--panel);border-bottom:1px solid var(--line);
         position:sticky;top:0;z-index:5;flex-wrap:wrap}
  h1{font-size:15px;margin:0;letter-spacing:.5px}
  .clock{font-size:22px;color:var(--acc);font-weight:700}
  .pill{padding:3px 9px;border-radius:20px;border:1px solid var(--line);color:var(--dim)}
  .pill.on{color:#04260f;background:var(--ok);border-color:var(--ok);font-weight:700}
  .stats{display:flex;gap:14px;flex-wrap:wrap;color:var(--dim)}
  .stats b{color:var(--txt)}
  main{display:grid;grid-template-columns:1.1fr 1fr;gap:14px;padding:14px 18px}
  section{background:var(--panel);border:1px solid var(--line);border-radius:8px;padding:12px}
  h2{font-size:12px;text-transform:uppercase;letter-spacing:1px;color:var(--dim);
     margin:0 0 10px;border-bottom:1px solid var(--line);padding-bottom:6px}
  .rooms{display:grid;grid-template-columns:repeat(5,1fr);gap:7px}
  .room{border:1px solid var(--line);border-radius:6px;padding:6px;text-align:center;
        background:#0b0f14;position:relative}
  .room .id{font-weight:700;font-size:14px}
  .room .t{color:var(--dim);font-size:10px;text-transform:uppercase}
  .room .g{font-size:10px;color:var(--txt);overflow:hidden;text-overflow:ellipsis;white-space:nowrap}
  .room.free{border-color:#238636}
  .room.dirty{border-color:var(--warn)}
  .room.occupied{border-color:var(--acc);background:#0c1524}
  .room.cleaning{border-color:#a371f7}
  .room.reserved{border-color:#f0883e}
  .badge{position:absolute;top:-7px;right:-4px;font-size:9px;padding:1px 5px;border-radius:8px;
         background:var(--warn);color:#000;font-weight:700}
  table{width:100%;border-collapse:collapse;font-size:12px}
  td,th{padding:4px 6px;border-bottom:1px solid var(--line);text-align:left;vertical-align:top}
  th{color:var(--dim);font-weight:600}
  .tag{display:inline-block;padding:1px 6px;border-radius:10px;font-size:10px;
       border:1px solid var(--line);color:var(--dim);margin-right:3px}
  .tag.safety,.tag.refund{background:#da3633;color:#fff;border-color:#da3633}
  .tag.late{background:var(--warn);color:#000;border-color:var(--warn)}
  .notice{border-left:3px solid var(--bad);padding:6px 8px;margin-bottom:8px;background:#1a0f10}
  .notice.done{border-color:var(--ok);opacity:.6}
  .log{max-height:340px;overflow:auto;font-size:11.5px}
  .log div{padding:2px 0;border-bottom:1px dashed #21262d;color:var(--dim)}
  .log b{color:var(--txt);font-weight:600}
  .k-error,.k-late,.k-NOTICE{color:var(--bad)}
  .k-urgent,.k-warn{color:var(--warn)}
  .k-assign,.k-reply,.k-arrival{color:var(--ok)}
  .wide{grid-column:1/-1}
  .controls button{background:#21262d;color:var(--txt);border:1px solid var(--line);
        border-radius:6px;padding:5px 12px;cursor:pointer;font:inherit;margin-right:6px}
  .controls button:hover{border-color:var(--acc);color:var(--acc)}
  .empty{color:var(--dim);font-style:italic}
  a{color:var(--acc)}
</style>
</head>
<body>
<header>
  <h1>AZZURRO HOTEL · LIVE CONTROL</h1>
  <div class="clock" id="clock">--:--</div>
  <span class="pill" id="state">connecting…</span>
  <div class="stats" id="stats"></div>
  <div class="controls" style="margin-left:auto">
    <button onclick="api('/api/pause')">Pause</button>
    <button onclick="api('/api/resume')">Resume</button>
    <button onclick="load()">Refresh</button>
  </div>
</header>
<main>
  <section>
    <h2>Rooms (20 · 4 floors)</h2>
    <div class="rooms" id="rooms"></div>
    <div style="margin-top:8px;color:var(--dim);font-size:11px">
      <span class="tag">green=free · blue=occupied · orange=reserved · yellow=dirty · purple=cleaning</span>
    </div>
  </section>
  <section>
    <h2>Bookings &amp; arrivals</h2>
    <div id="bookings" style="max-height:300px;overflow:auto"></div>
  </section>
  <section>
    <h2>Guest messages</h2>
    <div id="messages" style="max-height:260px;overflow:auto"></div>
  </section>
  <section>
    <h2>Notices</h2>
    <div id="notices" style="max-height:260px;overflow:auto"></div>
  </section>
  <section class="wide">
    <h2>Activity log</h2>
    <div class="log" id="log"></div>
  </section>
</main>
<script>
const esc = s => String(s==null?'':s).replace(/[&<>"]/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;'}[c]));
async function api(url, body){
  try{
    await fetch(url,{method:body?'POST':'GET',
      headers:body?{'Content-Type':'application/json'}:undefined,
      body:body?JSON.stringify(body):undefined});
    setTimeout(load,300);
  }catch(e){console.error(e);}
}
async function load(){
  let d;
  try{ d = await (await fetch('/api/state')).json(); }
  catch(e){ document.getElementById('state').textContent='offline'; return; }
  document.getElementById('clock').textContent = d.hotel_time || '--:--';
  const st = document.getElementById('state');
  st.textContent = d.finished ? 'DAY FINISHED' : (d.paused ? 'PAUSED' : (d.started ? 'RUNNING' : 'WAITING FOR DAY'));
  st.className = 'pill' + (d.started && !d.finished && !d.paused ? ' on' : '');
  const s = d.stats || {};
  document.getElementById('stats').innerHTML =
    `assigned <b>${s.assigned||0}</b> · replies <b>${s.replies||0}</b> · cleaned <b>${s.cleaned||0}</b>` +
    ` · repairs <b>${s.repairs||0}</b> · notices <b>${s.notices_done||0}/${s.notices||0}</b>` +
    ` · late replies <b>${s.late_replies||0}</b> · events <b>${s.events||0}</b>` +
    (d.last_error ? ` · <span style="color:var(--bad)">err: ${esc(d.last_error)}</span>` : '');

  document.getElementById('rooms').innerHTML = (d.rooms||[]).map(r=>{
    let cls='free', extra='';
    if(r.occupied_by){cls='occupied'; extra=esc(r.occupied_by);}
    else if(r.reserved_for){cls='reserved'; extra='reserved';}
    else if(!r.clean){cls='dirty'; extra='dirty';}
    if(r.cleaner_inside) cls='cleaning';
    const badge = (!r.clean && r.dirty_since!=null) ? `<span class="badge">dirty</span>` : '';
    return `<div class="room ${cls}">${badge}<div class="id">${esc(r.room)}</div>
      <div class="t">${esc(r.type)} · fl ${esc(r.floor)}</div>
      <div class="g">${extra||'—'}</div></div>`;
  }).join('');

  document.getElementById('bookings').innerHTML = (d.bookings||[]).length ? `<table>
    <tr><th>guest</th><th>type</th><th>room</th><th>arrival</th><th>status</th><th>comment</th></tr>` +
    (d.bookings||[]).map(b=>{
      const status = b.cancelled?'<span class="tag">cancelled</span>'
        : b.arrived?'<span class="tag" style="border-color:var(--ok);color:var(--ok)">in house</span>'
        : `<span class="tag">arrives ${esc(b.arrival_time||'?')}</span>`;
      return `<tr><td><b>${esc(b.guest)}</b><br><span style="color:var(--dim)">${esc(b.booking_id)}</span></td>
        <td>${esc(b.type)}${b.step_free?' 🔻step-free':''}${b.children?' 👶'+esc(b.children):''}</td>
        <td>${b.room?`<b>${esc(b.room)}</b>`:'<span class="tag late">NONE</span>'}</td>
        <td>${esc(b.arrival_time||b.checkout_due||'')}</td><td>${status}</td>
        <td style="color:var(--dim)">${esc((b.comment||'').slice(0,70))}</td></tr>`;
    }).join('') + '</table>' : '<div class="empty">no bookings yet</div>';

  document.getElementById('messages').innerHTML = (d.messages||[]).length ? `<table>
    <tr><th>from</th><th>message</th><th>topics</th><th>due</th></tr>` +
    (d.messages||[]).map(m=>{
      const tags = (m.topics||[]).map(t=>`<span class="tag ${t}">${esc(t)}</span>`).join('');
      const late = !m.replied ? `<span class="tag late">due ${esc(m.deadline||'?')}</span>` : '';
      return `<tr><td>${esc(m.guest||m.booking_id)}</td>
        <td>${esc((m.text||'').slice(0,110))}</td>
        <td>${tags}${m.replied?'<span class="tag" style="border-color:var(--ok);color:var(--ok)">replied</span>':''}${late}</td>
        <td>${esc(m.deadline||'')}</td></tr>`;
    }).join('') + '</table>' : '<div class="empty">no messages</div>';

  document.getElementById('notices').innerHTML = (d.notices||[]).length ?
    (d.notices||[]).map(n=>`<div class="notice ${n.done?'done':''}">
      <b>${esc(n.notice_id)}</b> ${n.done?'✅':'⏳'} deadline <b>${esc(n.deadline||'—')}</b><br/>
      ${esc(n.text)}${n.tasks&&n.tasks.length?`<br/><span style="color:var(--dim)">tasks: ${esc(JSON.stringify(n.tasks))}</span>`:''}
      ${n.error?`<br/><span style="color:var(--bad)">${esc(n.error)}</span>`:''}</div>`).join('')
    : '<div class="empty">no notices</div>';

  document.getElementById('log').innerHTML = (d.log||[]).slice().reverse().map(e=>
    `<div><b>[${esc(e.at)}]</b> <span class="k-${esc(e.kind)}">${esc(e.kind)}</span> ${esc(e.text)}</div>`
  ).join('');
}
load();
setInterval(load, 2000);
</script>
</body>
</html>
"""


class AssignBody(BaseModel):
    booking_id: str
    room: str


class RoomBody(BaseModel):
    room: str


class ReplyBody(BaseModel):
    message_id: str
    text: str
    topics: list[str] = Field(default_factory=lambda: ["question"])
    escalate: bool = False


def create_app(engine: Engine) -> FastAPI:
    app = FastAPI(title="Azzurro Hotel Control", docs_url="/api/docs", openapi_url="/api/openapi.json")
    app.state.engine = engine

    @app.get("/", response_class=HTMLResponse)
    async def index() -> str:
        return DASHBOARD

    @app.get("/api/state")
    async def state() -> JSONResponse:
        return JSONResponse(engine.state.snapshot())

    @app.get("/api/log")
    async def log() -> dict[str, Any]:
        return {"log": [{"at": e.at, "kind": e.kind, "text": e.text} for e in engine.state.log]}

    @app.post("/api/pause")
    async def pause() -> dict[str, Any]:
        engine.state.paused = True
        engine.state.add_log("system", "paused by operator")
        return {"paused": True}

    @app.post("/api/resume")
    async def resume() -> dict[str, Any]:
        engine.state.paused = False
        engine.state.add_log("system", "resumed by operator")
        return {"paused": False}

    @app.post("/api/assign")
    async def assign(body: AssignBody) -> dict[str, Any]:
        result = await engine.api.assign(body.booking_id, body.room)
        b = engine.state.bookings.get(body.booking_id)
        if b:
            b.assigned_room = body.room
            b.desired_room = body.room
            b.posted_room = body.room
            b.room = body.room
        engine.state.add_log("manual", f"assign {body.booking_id} -> {body.room}")
        return {"ok": True, "result": result}

    @app.post("/api/clean")
    async def clean(body: RoomBody) -> dict[str, Any]:
        result = await engine.api.clean(body.room)
        engine.state.pending_cleans[body.room] = engine.state.now_min
        engine.state.add_log("manual", f"clean room {body.room}")
        return {"ok": True, "result": result}

    @app.post("/api/repair")
    async def repair(body: RoomBody) -> dict[str, Any]:
        result = await engine.api.repair(body.room)
        engine.state.repair_room = body.room
        engine.state.repair_busy_until = engine.state.now_min + 45
        engine.state.add_log("manual", f"repair room {body.room}")
        return {"ok": True, "result": result}

    @app.post("/api/reply")
    async def reply(body: ReplyBody) -> dict[str, Any]:
        m = engine.state.messages.get(body.message_id)
        if m and m.replied:
            raise HTTPException(400, "message already replied to")
        result = await engine.api.reply(body.message_id, body.text, body.topics, body.escalate)
        if m:
            m.replied = True
            m.replied_at = engine.state.now_min
            m.topics = body.topics
            m.escalate = body.escalate
            m.reply_text = body.text
        engine.state.stats["replies"] += 1
        engine.state.add_log("manual", f"reply to {body.message_id}")
        return {"ok": True, "result": result}

    @app.get("/api/health")
    async def health() -> dict[str, Any]:
        s = engine.state
        return {"ok": True, "hotel_time": s.hotel_time, "started": s.started,
                "finished": s.finished, "requests": engine.api.requests_made}

    @app.exception_handler(Exception)
    async def on_error(request, exc):  # pragma: no cover
        return JSONResponse(status_code=500, content={"error": html.escape(str(exc))})

    return app
