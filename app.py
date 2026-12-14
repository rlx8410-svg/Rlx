import json
import os
import queue
import threading
import time
from flask import Flask, Response, jsonify, render_template, request

app = Flask(__name__)

DATA_FILE = os.path.join(os.path.dirname(__file__), "game_state.json")
STATE_LOCK = threading.Lock()
SUBSCRIBERS = []
SUB_LOCK = threading.Lock()

BANK_RAW = [
    ["النحو", "اذكر حرف جر", [["من", 30], ["في", 25], ["إلى", 20], ["على", 15], ["عن", 10]]],
    ["النحو", "اذكر أداة استفهام", [["هل", 28], ["ما", 22], ["من", 20], ["أين", 15], ["كيف", 10], ["متى", 5]]],
    ["النحو", "اذكر حرف عطف", [["الواو", 35], ["الفاء", 22], ["ثم", 20], ["أو", 15], ["بل", 8]]],
    ["النحو", "اذكر اسم إشارة", [["هذا", 38], ["هذه", 26], ["ذلك", 16], ["هؤلاء", 12], ["تلك", 8]]],
    ["النحو", "اذكر ضميراً منفصلاً", [["أنا", 28], ["هو", 24], ["نحن", 18], ["أنت", 18], ["هم", 12]]],
    ["النحو", "اذكر فعلاً من أخوات كان", [["كان", 38], ["أصبح", 24], ["ليس", 16], ["ظلّ", 12], ["صار", 10]]],
    ["النحو", "اذكر حرفاً ناسخاً من أخوات (إنّ)", [["إنّ", 40], ["أنّ", 22], ["كأنّ", 14], ["لكنّ", 14], ["ليت", 6]]],
    ["المرادفات والأضداد", "اذكر مرادفاً لكلمة (جميل)", [["رائع", 34], ["حسن", 28], ["بديع", 16], ["أنيق", 12], ["وسيم", 10]]],
    ["المرادفات والأضداد", "اذكر ضداً لكلمة (الكرم)", [["البخل", 60], ["الشح", 18], ["اللؤم", 12], ["الإمساك", 10]]],
    ["البلاغة", "اذكر فناً من فنون البلاغة", [["التشبيه", 40], ["الاستعارة", 30], ["الكناية", 20], ["الطباق", 10]]],
]


def make_bank():
    bank = []
    for idx, row in enumerate(BANK_RAW, start=1):
        answers = sorted([{"t": t, "p": int(p)} for t, p in row[2]], key=lambda x: x["p"], reverse=True)
        bank.append({"id": f"e{idx}", "cat": row[0], "q": row[1], "a": answers})
    return bank


def default_state():
    return {
        "teams": [
            {"name": "فريق النحاة", "players": 4, "score": 0},
            {"name": "فريق البلغاء", "players": 4, "score": 0},
        ],
        "settings": {
            "vol": 0.8,
            "music": True,
            "sfx": True,
            "mute": False,
            "timer": 20,
            "rounds": 5,
        },
        "screen": "intro",
        "game": None,
        "bank": make_bank(),
        "version": 1,
    }


def load_state():
    if os.path.exists(DATA_FILE):
        try:
            with open(DATA_FILE, "r", encoding="utf-8") as f:
                data = json.load(f)
                base = default_state()
                base.update({k: v for k, v in data.items() if k != "settings"})
                base["settings"].update(data.get("settings") or {})
                return base
        except Exception:
            pass
    return default_state()


def save_state_locked(state):
    state["version"] = int(state.get("version", 0)) + 1
    tmp_path = DATA_FILE + ".tmp"
    with open(tmp_path, "w", encoding="utf-8") as f:
        json.dump(state, f, ensure_ascii=False, indent=2)
    os.replace(tmp_path, DATA_FILE)


STATE = load_state()


def broadcast(payload):
    with SUB_LOCK:
        dead = []
        for q in SUBSCRIBERS:
            try:
                q.put_nowait(payload)
            except Exception:
                dead.append(q)
        for q in dead:
            SUBSCRIBERS.remove(q)


@app.route("/")
@app.route("/play")
def play_view():
    return render_template("play.html")


@app.route("/admin")
def admin_view():
    return render_template("admin.html")


@app.route("/api/state", methods=["GET"])
def get_state():
    with STATE_LOCK:
        return jsonify(STATE)


@app.route("/api/state", methods=["POST"])
def update_state():
    body = request.get_json(silent=True) or {}
    new_state = body.get("state")
    evt = body.get("event")
    if not isinstance(new_state, dict):
        return jsonify({"ok": False, "error": "Invalid state payload"}), 400
    with STATE_LOCK:
        for k in ("teams", "settings", "screen", "game", "bank"):
            if k in new_state:
                STATE[k] = new_state[k]
        save_state_locked(STATE)
        snapshot = dict(STATE)
    broadcast({"type": "state", "state": snapshot})
    if isinstance(evt, dict) and evt.get("type"):
        broadcast(evt)
    return jsonify({"ok": True, "version": snapshot["version"]})


@app.route("/api/event", methods=["POST"])
def send_event():
    evt = request.get_json(silent=True) or {}
    if evt.get("type"):
        broadcast(evt)
    return jsonify({"ok": True})


@app.route("/api/stream")
def stream():
    q = queue.Queue(maxsize=100)
    with SUB_LOCK:
        SUBSCRIBERS.append(q)

    def gen():
        try:
            with STATE_LOCK:
                init_payload = json.dumps({"type": "state", "state": STATE}, ensure_ascii=False)
            yield f"data: {init_payload}\n\n"
            while True:
                try:
                    msg = q.get(timeout=20)
                    yield f"data: {json.dumps(msg, ensure_ascii=False)}\n\n"
                except queue.Empty:
                    yield ": keepalive\n\n"
        except GeneratorExit:
            pass
        finally:
            with SUB_LOCK:
                if q in SUBSCRIBERS:
                    SUBSCRIBERS.remove(q)

    return Response(gen(), mimetype="text/event-stream", headers={
        "Cache-Control": "no-cache",
        "X-Accel-Buffering": "no",
    })


if __name__ == "__main__":
    port = int(os.environ.get("PORT", 5000))
    app.run(host="0.0.0.0", port=port, threaded=True)
