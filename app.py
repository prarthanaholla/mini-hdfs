"""Dashboard: a small web server that turns browser requests into client calls."""

import re
import tempfile

from flask import Flask, jsonify, render_template, request, send_file

import client
from config import HOST, WEB_PORT

app = Flask(__name__)


@app.errorhandler(client.HdfsError)
def hdfs_error(e):
    return jsonify(error=str(e)), 503


@app.get("/")
def index():
    return render_template("index.html")


@app.get("/api/status")
def api_status():
    return jsonify(client.status())


@app.post("/api/files")
def api_upload():
    f = request.files.get("file")
    if not f or not f.filename:
        return jsonify(error="No file was provided."), 400
    name = re.split(r"[/\\]", f.filename)[-1]
    size = f.stream.seek(0, 2)
    f.stream.seek(0)
    return jsonify(client.upload(name, f.stream, size))


@app.get("/api/files/<path:name>")
def api_download(name):
    # Rebuilt into a temporary file first, so the browser only ever receives a
    # file that has already passed its integrity check.
    target = tempfile.TemporaryFile()
    try:
        client.download(name, target)
    except client.HdfsError:
        target.close()
        raise
    target.seek(0)
    return send_file(target, as_attachment=True, download_name=name,
                     mimetype="application/octet-stream")


@app.delete("/api/files/<path:name>")
def api_delete(name):
    return jsonify(client.delete(name))


@app.post("/api/verify/<path:name>")
def api_verify(name):
    return jsonify(client.verify(name))


@app.post("/api/checkpoint")
def api_checkpoint():
    return jsonify(client.request_checkpoint())


if __name__ == "__main__":
    app.run(host=HOST, port=WEB_PORT, threaded=True)
