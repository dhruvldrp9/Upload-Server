#!/usr/bin/env python3
"""
╔══════════════════════════════════════════════════════════╗
║          Large-File Upload Server  v1.0                  ║
║  Flask · Pure Python · Windows / macOS / Linux           ║
║  Streams directly to disk — handles 15 GB+ with ease    ║
╚══════════════════════════════════════════════════════════╝

Quick start
───────────
  pip install -r requirements.txt
  python server.py
  # Public URL (separate terminal):
  ngrok http 5000

Endpoints
─────────
  GET  /                          → Browser UI
  POST /upload                    → Multipart upload  (browser / curl -F)
  POST /upload/stream?filename=X  → Raw-body upload   (fastest for huge files)
  GET  /progress/<uid>            → JSON upload progress
  GET  /files                     → JSON list of uploaded files
  GET  /files/<filename>          → Download a file

curl examples
─────────────
  # Multipart (any client, double disk-write for files >500 KB):
  curl -X POST -F "file=@/path/to/file.zip" http://localhost:5000/upload

  # Raw stream — single disk write, best for 15 GB files:
  curl -X POST --data-binary @/path/to/bigfile.bin \
    "http://localhost:5000/upload/stream?filename=bigfile.bin"

  # With progress bar:
  curl -# -X POST --data-binary @/path/to/bigfile.bin \
    "http://localhost:5000/upload/stream?filename=bigfile.bin"

  # Python requests — raw stream:
  import requests
  with open("/path/to/bigfile.bin", "rb") as f:
      r = requests.post("http://localhost:5000/upload/stream",
                        params={"filename": "bigfile.bin"},
                        data=f, stream=True)
  print(r.json())
"""

import os
import uuid
import time
import threading
from pathlib import Path
from datetime import datetime

from flask import Flask, request, jsonify, render_template_string, send_from_directory
from werkzeug.utils import secure_filename

# ═══════════════════════════════ CONFIG ═══════════════════════════════════════

UPLOAD_DIR = Path(__file__).resolve().parent / "uploads"
UPLOAD_DIR.mkdir(parents=True, exist_ok=True)

PORT   = 5000
CHUNK  = 4 * 1024 * 1024   # 4 MB I/O buffer — tweak if needed

app = Flask(__name__)
app.config["MAX_CONTENT_LENGTH"] = None  # remove Flask's 16 MB default cap

# per-upload progress store  { uid → dict }
_progress: dict = {}
_lock = threading.Lock()


# ═══════════════════════════════ HELPERS ══════════════════════════════════════

def human_size(n: int) -> str:
    """Bytes → human-readable string."""
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if n < 1024:
            return f"{n:.1f} {unit}"
        n /= 1024
    return f"{n:.1f} PB"


def safe_name(raw: str) -> str:
    """Sanitise a filename; produce a timestamped fallback if empty."""
    name = secure_filename(raw or "")
    return name if name else f"file_{int(time.time())}"


def unique_dest(name: str) -> Path:
    """Return a path in UPLOAD_DIR that won't overwrite an existing file."""
    dest = UPLOAD_DIR / name
    if not dest.exists():
        return dest
    stem, suf = Path(name).stem, Path(name).suffix
    tag = str(uuid.uuid4())[:6]
    return UPLOAD_DIR / f"{stem}_{tag}{suf}"


def stream_to_disk(src, dest: Path, uid: str, total: int) -> int:
    """
    Read *src* in CHUNK-sized pieces, write every byte to *dest*.
    Max RAM used at any time ≈ CHUNK (4 MB), regardless of file size.
    Updates _progress[uid] after every chunk.
    Returns total bytes written.
    """
    written = 0
    t0 = time.monotonic()

    with open(dest, "wb") as fout:
        while True:
            chunk = src.read(CHUNK)
            if not chunk:
                break
            fout.write(chunk)
            written += len(chunk)
            elapsed = max(time.monotonic() - t0, 1e-9)
            with _lock:
                _progress[uid].update(
                    done  = written,
                    speed = int(written / elapsed),
                    pct   = round(100 * written / total, 1) if total else None,
                )

    with _lock:
        _progress[uid]["status"] = "done"

    return written


# ════════════════════════════ HTML TEMPLATE ════════════════════════════════════

HTML = r"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>Upload Server</title>
<style>
*,*::before,*::after{box-sizing:border-box;margin:0;padding:0}
:root{
  --bg:#0d1117;--s1:#161b22;--s2:#21262d;--border:#30363d;
  --text:#e6edf3;--muted:#8b949e;
  --accent:#7c6df4;--accent-l:#a78bfa;
  --green:#3fb950;--red:#f85149;--yellow:#d29922;
}
body{background:var(--bg);color:var(--text);font-family:'Segoe UI',system-ui,sans-serif;padding:28px 20px;min-height:100vh}
a{color:var(--accent-l)}
.wrap{max-width:880px;margin:0 auto}

/* HEADER */
header{display:flex;align-items:center;gap:14px;margin-bottom:26px}
header .ico{font-size:2.4rem}
h1{font-size:1.45rem;font-weight:700;letter-spacing:-.01em}
.sub{font-size:.8rem;color:var(--muted);margin-top:3px}

/* BANNER */
.banner{display:flex;gap:10px;align-items:flex-start;
  background:rgba(210,153,34,.07);border:1px solid rgba(210,153,34,.25);
  border-radius:9px;padding:12px 15px;font-size:.81rem;color:var(--muted);margin-bottom:18px}
.banner code{background:rgba(210,153,34,.12);color:#e3b341;
  padding:1px 5px;border-radius:4px;font-family:monospace;font-size:.82rem}

/* CARD */
.card{background:var(--s1);border:1px solid var(--border);border-radius:12px;
  padding:22px;margin-bottom:18px}
.sec-title{font-size:.75rem;font-weight:600;text-transform:uppercase;
  letter-spacing:.08em;color:var(--muted);margin-bottom:16px}

/* DROP ZONE */
.dz{border:2px dashed var(--border);border-radius:10px;padding:46px 20px;
  text-align:center;cursor:pointer;transition:border-color .2s,background .2s;position:relative}
.dz:hover,.dz.over{border-color:var(--accent);background:rgba(124,109,244,.06)}
.dz input[type=file]{position:absolute;inset:0;opacity:0;cursor:pointer;width:100%;height:100%}
.dz .dz-ico{font-size:2.8rem;margin-bottom:10px}
.dz .dz-lbl{color:var(--muted);font-size:.95rem}
.dz .dz-lbl b{color:var(--text)}
.dz .dz-hint{font-size:.75rem;color:var(--muted);margin-top:7px}

/* QUEUE */
#queue{display:flex;flex-direction:column;gap:10px;margin-top:14px}
.qi{background:var(--s2);border-radius:8px;padding:13px 15px}
.qi-top{display:flex;justify-content:space-between;align-items:flex-start;gap:10px}
.qi-name{font-size:.87rem;font-weight:500;word-break:break-all}
.qi-meta{font-size:.75rem;color:var(--muted);margin-top:3px}
.bw{margin-top:9px;height:5px;background:var(--border);border-radius:99px;overflow:hidden}
.bar{height:100%;width:0%;border-radius:99px;background:var(--accent);transition:width .25s}
.bar.done{background:var(--green)}.bar.err{background:var(--red)}
.badge{font-size:.68rem;font-weight:700;letter-spacing:.04em;
  padding:2px 9px;border-radius:99px;white-space:nowrap;flex-shrink:0;margin-top:1px}
.badge.up{background:rgba(124,109,244,.18);color:var(--accent-l)}
.badge.done{background:rgba(63,185,80,.14);color:var(--green)}
.badge.err{background:rgba(248,81,73,.14);color:var(--red)}

/* CODE */
.cmd-lbl{font-size:.77rem;color:var(--muted);margin:14px 0 5px}
.code{background:#010409;border:1px solid var(--border);border-radius:7px;
  padding:11px 46px 11px 13px;font-family:Consolas,monospace;font-size:.79rem;
  color:#79c0ff;white-space:pre-wrap;word-break:break-all;position:relative}
.cp{position:absolute;top:7px;right:8px;background:var(--s2);
  border:1px solid var(--border);color:var(--muted);border-radius:5px;
  padding:2px 9px;font-size:.7rem;cursor:pointer;transition:color .15s}
.cp:hover{color:var(--text)}

/* FILE TABLE */
.row-hd{display:flex;align-items:center;justify-content:space-between;margin-bottom:14px}
.ref-btn{background:none;border:1px solid var(--border);color:var(--muted);
  border-radius:6px;padding:4px 13px;font-size:.75rem;cursor:pointer;transition:all .15s}
.ref-btn:hover{color:var(--text);border-color:var(--text)}
table{width:100%;border-collapse:collapse;font-size:.84rem}
th{text-align:left;padding:6px 10px;color:var(--muted);font-size:.75rem;
  font-weight:500;border-bottom:1px solid var(--border)}
td{padding:10px;border-bottom:1px solid rgba(48,54,61,.6);vertical-align:middle}
tr:last-child td{border-bottom:none}
tr:hover td{background:var(--s2)}
.dl{color:var(--accent-l);text-decoration:none;font-size:.8rem}
.dl:hover{text-decoration:underline}
.empty{text-align:center;color:var(--muted);padding:34px;font-size:.88rem}
</style>
</head>
<body>
<div class="wrap">

<header>
  <div class="ico">📤</div>
  <div>
    <h1>Upload Server</h1>
    <div class="sub">Streams directly to disk · No RAM spike · 15 GB+ supported</div>
  </div>
</header>

<div class="banner">
  <span style="font-size:1.1rem;flex-shrink:0">🌐</span>
  <span>For a public URL run <code>ngrok http 5000</code> in a separate terminal —
  share the <code>https://xxxx.ngrok-free.app</code> link with anyone uploading files.</span>
</div>

<!-- Upload -->
<div class="card">
  <div class="sec-title">Upload a file</div>
  <div class="dz" id="drop">
    <input type="file" id="fi" multiple>
    <div class="dz-ico">☁️</div>
    <div class="dz-lbl"><b>Click to browse</b> or drag &amp; drop files here</div>
    <div class="dz-hint">Any file type &nbsp;·&nbsp; No size limit &nbsp;·&nbsp; 15 GB+ supported</div>
  </div>
  <div id="queue"></div>
</div>

<!-- CLI -->
<div class="card">
  <div class="sec-title">CLI / scripted uploads</div>
  <div style="font-size:.8rem;color:var(--muted)">Replace
    <code style="color:#79c0ff;font-family:monospace">localhost:5000</code>
    with your ngrok URL for remote uploads.</div>

  <div class="cmd-lbl">📎 Multipart / form-data — works with every HTTP client</div>
  <div class="code" id="c1">curl -X POST -F "file=@/path/to/file.zip" http://localhost:5000/upload<button class="cp" onclick="cp('c1')">Copy</button></div>

  <div class="cmd-lbl">⚡ Raw stream — fastest for huge files (single disk write, no temp file)</div>
  <div class="code" id="c2">curl -X POST --data-binary @/path/to/bigfile.bin \
  "http://localhost:5000/upload/stream?filename=bigfile.bin"<button class="cp" onclick="cp('c2')">Copy</button></div>

  <div class="cmd-lbl">📊 Raw stream with curl progress bar</div>
  <div class="code" id="c3">curl -# -X POST --data-binary @/path/to/bigfile.bin \
  "http://localhost:5000/upload/stream?filename=bigfile.bin"<button class="cp" onclick="cp('c3')">Copy</button></div>

  <div class="cmd-lbl">🐍 Python — raw stream (memory-safe)</div>
  <div class="code" id="c4">import requests
with open("/path/to/bigfile.bin", "rb") as f:
    r = requests.post("http://localhost:5000/upload/stream",
                      params={"filename": "bigfile.bin"},
                      data=f)
print(r.json())<button class="cp" onclick="cp('c4')">Copy</button></div>

  <div class="cmd-lbl">🪟 PowerShell (Windows)</div>
  <div class="code" id="c5">Invoke-WebRequest -Uri "http://localhost:5000/upload/stream?filename=bigfile.bin" `
  -Method POST -InFile "C:\path\to\bigfile.bin" -ContentType "application/octet-stream"<button class="cp" onclick="cp('c5')">Copy</button></div>
</div>

<!-- Files -->
<div class="card">
  <div class="row-hd">
    <div class="sec-title" style="margin:0">Uploaded files</div>
    <button class="ref-btn" onclick="loadFiles()">↻ Refresh</button>
  </div>
  <div id="flist"><div class="empty">Loading…</div></div>
</div>

</div><!-- /wrap -->

<script>
const drop = document.getElementById('drop');
const fi   = document.getElementById('fi');
const q    = document.getElementById('queue');

drop.addEventListener('dragover', e => { e.preventDefault(); drop.classList.add('over'); });
drop.addEventListener('dragleave', () => drop.classList.remove('over'));
drop.addEventListener('drop', e => { e.preventDefault(); drop.classList.remove('over'); go([...e.dataTransfer.files]); });
fi.addEventListener('change', () => { go([...fi.files]); fi.value = ''; });

function go(files) { files.forEach(uploadOne); }

function uploadOne(file) {
  const id = 'u' + Math.random().toString(36).slice(2, 9);
  const el = document.createElement('div');
  el.className = 'qi'; el.id = id;
  el.innerHTML =
    `<div class="qi-top">
       <div class="qi-name">${esc(file.name)}</div>
       <span class="badge up" id="b${id}">Uploading</span>
     </div>
     <div class="qi-meta" id="m${id}">${fmt(file.size)} · 0%</div>
     <div class="bw"><div class="bar" id="p${id}"></div></div>`;
  q.prepend(el);

  const fd = new FormData();
  fd.append('file', file);
  const xhr = new XMLHttpRequest();
  xhr.open('POST', '/upload');
  const t0 = Date.now();

  xhr.upload.onprogress = e => {
    if (!e.lengthComputable) return;
    const pct = Math.round(100 * e.loaded / e.total);
    const spd = e.loaded / ((Date.now() - t0) / 1e3);
    document.getElementById('p' + id).style.width = pct + '%';
    document.getElementById('m' + id).textContent =
      `${fmt(e.loaded)} / ${fmt(e.total)} · ${pct}% · ${fmt(spd)}/s`;
  };

  xhr.onload = () => {
    const bar = document.getElementById('p' + id);
    const badge = document.getElementById('b' + id);
    const meta = document.getElementById('m' + id);
    if (xhr.status === 200) {
      const res = JSON.parse(xhr.responseText);
      bar.style.width = '100%'; bar.className = 'bar done';
      badge.className = 'badge done'; badge.textContent = 'Done ✓';
      meta.textContent = `${res.size_hr} · saved as "${res.filename}"`;
      loadFiles();
    } else {
      bar.className = 'bar err';
      badge.className = 'badge err'; badge.textContent = 'Failed';
      try { meta.textContent = JSON.parse(xhr.responseText).error; }
      catch { meta.textContent = 'Upload failed (status ' + xhr.status + ')'; }
    }
  };

  xhr.onerror = () => {
    document.getElementById('p' + id).className = 'bar err';
    document.getElementById('b' + id).className = 'badge err';
    document.getElementById('b' + id).textContent = 'Error';
    document.getElementById('m' + id).textContent = 'Network error — is the server running?';
  };

  xhr.send(fd);
}

function fmt(b) {
  const u = ['B','KB','MB','GB','TB']; let i = 0;
  while (b >= 1024 && i < u.length - 1) { b /= 1024; i++; }
  return b.toFixed(1) + ' ' + u[i];
}

function esc(s) {
  return s.replace(/&/g,'&amp;').replace(/</g,'&lt;').replace(/>/g,'&gt;');
}

function cp(id) {
  const el  = document.getElementById(id);
  const btn = el.querySelector('.cp');
  const cl  = el.cloneNode(true);
  cl.querySelector('.cp').remove();
  navigator.clipboard.writeText(cl.textContent.trim()).then(() => {
    btn.textContent = 'Copied!';
    setTimeout(() => btn.textContent = 'Copy', 2000);
  });
}

async function loadFiles() {
  const el = document.getElementById('flist');
  try {
    const d = await (await fetch('/files')).json();
    if (!d.files.length) { el.innerHTML = '<div class="empty">No files yet — upload something above.</div>'; return; }
    el.innerHTML = `<table>
<thead><tr><th>Filename</th><th>Size</th><th>Saved at</th><th></th></tr></thead>
<tbody>${d.files.map(f => `<tr>
  <td style="word-break:break-all">${esc(f.name)}</td>
  <td style="color:var(--muted);white-space:nowrap">${f.size_hr}</td>
  <td style="color:var(--muted);white-space:nowrap">${f.modified}</td>
  <td><a class="dl" href="${f.url}" download>⬇ Download</a></td>
</tr>`).join('')}</tbody></table>`;
  } catch { el.innerHTML = '<div class="empty">Could not load file list.</div>'; }
}

loadFiles();
setInterval(loadFiles, 15000);   // auto-refresh every 15 s
</script>
</body>
</html>"""


# ══════════════════════════════ ROUTES ════════════════════════════════════════

@app.route("/")
def index():
    return render_template_string(HTML)


@app.route("/upload", methods=["POST"])
def upload_multipart():
    """
    Multipart/form-data upload — for browsers and `curl -F`.

    Werkzeug streams files > 500 KB to a temp file on disk before the handler
    runs, so peak RAM = ~500 KB buffer + 4 MB copy chunk = tiny.
    The file is then copied from temp → UPLOAD_DIR.
    For the most efficient single-write path use /upload/stream instead.
    """
    if "file" not in request.files:
        return jsonify(error="No 'file' field found in the request."), 400

    fobj  = request.files["file"]
    name  = unique_dest(safe_name(fobj.filename)).name
    dest  = UPLOAD_DIR / name
    uid   = str(uuid.uuid4())[:8]
    total = request.content_length or 0

    with _lock:
        _progress[uid] = dict(
            filename=name, done=0, total=total,
            speed=0, pct=0, status="uploading", error=None,
        )

    try:
        written = stream_to_disk(fobj.stream, dest, uid, total)
    except Exception as exc:
        dest.unlink(missing_ok=True)
        with _lock:
            _progress[uid].update(status="error", error=str(exc))
        return jsonify(error=str(exc)), 500

    return jsonify(
        ok=True, uid=uid,
        filename=name,
        size=written, size_hr=human_size(written),
    )


@app.route("/upload/stream", methods=["POST"])
def upload_stream():
    """
    Raw-body upload — fastest method for large files.
    Writes DIRECTLY from the network socket to disk (single pass, no temp file).

    Usage:
        curl -X POST --data-binary @/path/to/bigfile.bin \
          "http://localhost:5000/upload/stream?filename=bigfile.bin"
    """
    raw   = request.args.get("filename", f"file_{int(time.time())}")
    name  = unique_dest(safe_name(raw)).name
    dest  = UPLOAD_DIR / name
    uid   = str(uuid.uuid4())[:8]
    total = request.content_length or 0

    with _lock:
        _progress[uid] = dict(
            filename=name, done=0, total=total,
            speed=0, pct=0, status="uploading", error=None,
        )

    try:
        written = stream_to_disk(request.stream, dest, uid, total)
    except Exception as exc:
        dest.unlink(missing_ok=True)
        with _lock:
            _progress[uid].update(status="error", error=str(exc))
        return jsonify(error=str(exc)), 500

    return jsonify(
        ok=True, uid=uid,
        filename=name,
        size=written, size_hr=human_size(written),
    )


@app.route("/progress/<uid>")
def get_progress(uid: str):
    """Return real-time upload progress for the given upload ID."""
    with _lock:
        data = dict(_progress.get(uid, {}))
    if not data:
        return jsonify(error="Unknown upload ID."), 404
    data["speed_hr"] = human_size(data.get("speed", 0)) + "/s"
    data["done_hr"]  = human_size(data.get("done", 0))
    data["total_hr"] = human_size(data.get("total", 0)) if data.get("total") else "unknown"
    return jsonify(data)


@app.route("/files")
def list_files():
    """Return a JSON list of every file in UPLOAD_DIR."""
    files = []
    for p in sorted(UPLOAD_DIR.iterdir(), key=lambda x: -x.stat().st_mtime):
        if p.is_file():
            s = p.stat()
            files.append(dict(
                name     = p.name,
                size     = s.st_size,
                size_hr  = human_size(s.st_size),
                modified = datetime.fromtimestamp(s.st_mtime).strftime("%Y-%m-%d %H:%M:%S"),
                url      = f"/files/{p.name}",
            ))
    return jsonify(files=files, count=len(files))


@app.route("/files/<path:filename>")
def download_file(filename: str):
    """Stream a file back to the client as a download."""
    return send_from_directory(UPLOAD_DIR, filename, as_attachment=True)


# ══════════════════════════════ ENTRY POINT ═══════════════════════════════════

if __name__ == "__main__":
    sep = "─" * 54

    print(f"\n{sep}")
    print("  📤  Large-File Upload Server")
    print(sep)
    print(f"  Upload dir  :  {UPLOAD_DIR}")
    print(f"  Local UI    :  http://127.0.0.1:{PORT}")
    print(f"  All ifaces  :  http://0.0.0.0:{PORT}")
    print()
    print("  Public URL via ngrok:")
    print(f"    ngrok http {PORT}   ← run in a separate terminal")
    print(sep)

    # Prefer waitress (production-grade, cross-platform WSGI server).
    # Falls back to Flask's built-in dev server if waitress is not installed.
    try:
        from waitress import serve  # type: ignore
        print("  WSGI server :  waitress  (production-grade)")
        print(f"{sep}\n")
        serve(
            app,
            host="0.0.0.0",
            port=PORT,
            threads=8,
            channel_timeout=7200,   # 2-hour timeout — enough for any 15 GB upload
            recv_bytes=CHUNK,
        )
    except ImportError:
        print("  WSGI server :  Flask dev server")
        print("  Tip: pip install waitress for better large-file performance")
        print(f"{sep}\n")
        app.run(host="0.0.0.0", port=PORT, debug=False, threaded=True)