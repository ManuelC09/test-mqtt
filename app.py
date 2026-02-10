import os
import time
import threading
from collections import defaultdict, deque

from flask import Flask, render_template, request, jsonify
from dotenv import load_dotenv
import paho.mqtt.client as mqtt

load_dotenv()

MQTT_HOST = os.getenv("MQTT_HOST", "mqtt.telesalud-ni.org")
MQTT_PORT = int(os.getenv("MQTT_PORT", "1883"))  # SIN TLS
MQTT_USER = os.getenv("MQTT_USER", "")
MQTT_PASS = os.getenv("MQTT_PASS", "")

app = Flask(__name__)

# Guarda últimos mensajes por topic (en memoria)
MAX_PER_TOPIC = 50
messages_by_topic = defaultdict(lambda: deque(maxlen=MAX_PER_TOPIC))
subscribed_topics = set()

mqtt_client = None
mqtt_ready = False
mqtt_status = {"connected": False, "last_error": None, "last_event": None}

_mqtt_lock = threading.Lock()
_mqtt_started = False


def on_connect(client, userdata, flags, rc, properties=None):
    mqtt_status["connected"] = (rc == 0)
    mqtt_status["last_event"] = f"on_connect rc={rc}"
    mqtt_status["last_error"] = None if rc == 0 else f"Connect failed rc={rc}"

    # Re-suscribir a topics ya seleccionados
    if rc == 0:
        for t in list(subscribed_topics):
            client.subscribe(t)


def on_disconnect(client, userdata, rc, properties=None):
    mqtt_status["connected"] = False
    mqtt_status["last_event"] = f"on_disconnect rc={rc}"


def on_message(client, userdata, msg):
    try:
        payload = msg.payload.decode("utf-8", errors="replace")
    except Exception:
        payload = str(msg.payload)

    messages_by_topic[msg.topic].appendleft({
        "ts": time.time(),
        "topic": msg.topic,
        "payload": payload,
        "qos": msg.qos,
        "retain": bool(msg.retain),
    })


def init_mqtt():
    """Inicia MQTT una sola vez (importante para Gunicorn/Render)."""
    global mqtt_client, mqtt_ready, _mqtt_started

    with _mqtt_lock:
        if _mqtt_started:
            return
        _mqtt_started = True

    client = mqtt.Client(
        client_id=f"flask-mqtt-tester-{int(time.time())}",
        protocol=mqtt.MQTTv311,
        clean_session=True
    )

    if MQTT_USER:
        client.username_pw_set(MQTT_USER, MQTT_PASS)

    client.on_connect = on_connect
    client.on_disconnect = on_disconnect
    client.on_message = on_message

    try:
        client.connect(MQTT_HOST, MQTT_PORT, keepalive=60)
        client.loop_start()
        mqtt_client = client
        mqtt_ready = True
        mqtt_status["last_event"] = "MQTT init OK (connecting...)"
        mqtt_status["last_error"] = None
    except Exception as e:
        mqtt_status["last_error"] = str(e)
        mqtt_status["last_event"] = "MQTT init FAILED"
        mqtt_ready = False


@app.before_request
def _ensure_mqtt_started():
    # Asegura que MQTT arranque también bajo Gunicorn (Render)
    if not _mqtt_started:
        init_mqtt()


@app.route("/", methods=["GET"])
def index():
    return render_template(
        "index.html",
        host=MQTT_HOST,
        port=MQTT_PORT,
        user=MQTT_USER,
        connected=mqtt_status["connected"],
        last_event=mqtt_status["last_event"],
        last_error=mqtt_status["last_error"],
        topics=sorted(list(subscribed_topics)),
    )


@app.route("/api/status", methods=["GET"])
def api_status():
    return jsonify({
        "connected": mqtt_status["connected"],
        "last_event": mqtt_status["last_event"],
        "last_error": mqtt_status["last_error"],
        "host": MQTT_HOST,
        "port": MQTT_PORT,
        "user": MQTT_USER,
        "topics": sorted(list(subscribed_topics))
    })


@app.route("/api/subscribe", methods=["POST"])
def api_subscribe():
    if not mqtt_ready or mqtt_client is None:
        return jsonify({"ok": False, "error": "MQTT no inicializado / no conectado"}), 500

    topic = request.form.get("topic", "").strip()
    if not topic:
        return jsonify({"ok": False, "error": "Topic vacío"}), 400

    subscribed_topics.add(topic)
    try:
        mqtt_client.subscribe(topic)
        return jsonify({"ok": True, "topic": topic})
    except Exception as e:
        return jsonify({"ok": False, "error": str(e)}), 500


@app.route("/api/unsubscribe", methods=["POST"])
def api_unsubscribe():
    if not mqtt_ready or mqtt_client is None:
        return jsonify({"ok": False, "error": "MQTT no inicializado / no conectado"}), 500

    topic = request.form.get("topic", "").strip()
    if not topic:
        return jsonify({"ok": False, "error": "Topic vacío"}), 400

    if topic in subscribed_topics:
        subscribed_topics.remove(topic)

    try:
        mqtt_client.unsubscribe(topic)
        return jsonify({"ok": True, "topic": topic})
    except Exception as e:
        return jsonify({"ok": False, "error": str(e)}), 500


@app.route("/api/publish", methods=["POST"])
def api_publish():
    if not mqtt_ready or mqtt_client is None:
        return jsonify({"ok": False, "error": "MQTT no inicializado / no conectado"}), 500

    topic = request.form.get("topic", "").strip()
    payload = request.form.get("payload", "")
    qos = int(request.form.get("qos", "0"))
    retain = request.form.get("retain", "off") == "on"

    if not topic:
        return jsonify({"ok": False, "error": "Topic vacío"}), 400

    try:
        res = mqtt_client.publish(topic, payload=payload, qos=qos, retain=retain)
        return jsonify({"ok": True, "topic": topic, "mid": res.mid, "rc": res.rc})
    except Exception as e:
        return jsonify({"ok": False, "error": str(e)}), 500


@app.route("/api/messages", methods=["GET"])
def api_messages():
    topic = request.args.get("topic", "").strip()
    if topic:
        msgs = list(messages_by_topic.get(topic, []))
        return jsonify({"topic": topic, "messages": msgs})

    out = {}
    for t, dq in messages_by_topic.items():
        out[t] = list(dq)[:5]
    return jsonify({"topics": out})
