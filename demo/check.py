"""Check the shipped notebooks and dashboard through their real services."""
import base64
from contextlib import closing, contextmanager
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import time
from urllib.error import HTTPError
from urllib.request import Request, urlopen
from uuid import uuid4

import websocket

ZEPPELIN = os.environ.get("ZEPPELIN_URL", "http://localhost:8090")
GRAFANA = os.environ.get("GRAFANA_URL", "http://localhost:3000")
JUPYTER = os.environ.get("JUPYTER_URL", "http://localhost:8888")
CACHE = Path("/cache/store.db")
LAG_TITLE = "How far the cache is behind Kafka"
FRESHNESS_TOPICS = {"shop-orders", "shop-payments", "shop-delivery-events"}


def http(url, data=None, method=None, headers=None):
    request = Request(url, data=None if data is None else json.dumps(data).encode(),
                      headers={"Content-Type": "application/json", **(headers or {})}, method=method)
    try:
        response = urlopen(request, timeout=120)
    except HTTPError as error:
        response = error
    with response:
        body = response.read()
        return response.status, json.loads(body) if body else None


def api(path, data=None):
    status, result = http(ZEPPELIN + "/api" + path, data)
    assert status == 200 and result["status"] == "OK", (status, result)
    return result["body"]


def zeppelin_checks():
    shipped = json.loads(Path(__file__).with_name("zeppelin").joinpath("store.json").read_text())
    name = shipped["name"]
    note_id = next(n["id"] for n in api("/notebook") if n.get("path", n.get("name", "")).lstrip("/") == name)
    note = api("/notebook/" + note_id)
    assert {p["title"] for p in shipped["paragraphs"]} <= {p["title"] for p in note["paragraphs"]}
    assert any(p["title"] == LAG_TITLE and p["text"].strip() == "%store\nSHOW LAG shop-*"
               for p in note["paragraphs"]), "Zeppelin has the shipped SHOW LAG paragraph"
    for paragraph in note["paragraphs"]:
        result = api(f"/notebook/run/{note_id}/{paragraph['id']}", {})
        print(paragraph["title"], json.dumps(result), flush=True)
        if result["code"] != "SUCCESS" or not any(
                m["type"] == "TABLE" and len(m["data"].strip().splitlines()) > 1 for m in result["msg"]):
            raise RuntimeError("Failed paragraph: " + paragraph["title"])
        if paragraph["title"] == LAG_TITLE:
            data = next(m["data"] for m in result["msg"] if m["type"] == "TABLE").strip().splitlines()
            assert data[0].split("\t") == ["table_name", "partitions", "cached_up_to", "kafka_end", "lag", "newest_cached"], data[0]
            assert FRESHNESS_TOPICS <= {row.split("\t")[0] for row in data[1:]}, data
        if paragraph["title"] in ("Masked customer join", "Transformed customer notes"):
            for message in result["msg"]:
                if message["type"] == "TABLE":
                    data = message["data"]
                    assert "@example.test" not in data and "Example Street" not in data and "demo-private-token" not in data
                    assert "192.0.2.15" not in data and "+1-555" not in data
                    if paragraph["title"] == "Transformed customer notes":
                        assert "[email removed]" in data


@contextmanager
def unchanged_cache(path):
    # Test control only, not a reader's connection: hold the SQLite writer slot so the
    # scheduled SYNC cannot change the baseline while Grafana and Jupyter are checked.
    # Finish checkpointing committed frames before hashing; WAL/SHM bytes are coordination,
    # not the file whose contents these readers promise to leave unchanged (PLAN §6.7).
    with closing(sqlite3.connect(f"file:{path}?mode=rw", uri=True, timeout=120, isolation_level=None)) as gate:
        gate.execute("BEGIN IMMEDIATE")
        try:
            with closing(sqlite3.connect(f"file:{path}?mode=rw", uri=True)) as checkpoint:
                busy, logged, copied = checkpoint.execute("PRAGMA wal_checkpoint(PASSIVE)").fetchone()
                assert busy == 0 and logged == copied, (busy, logged, copied)
            with path.open("rb") as source:
                before = hashlib.file_digest(source, "sha256").hexdigest()
            yield
            with path.open("rb") as source:
                after = hashlib.file_digest(source, "sha256").hexdigest()
            assert before == after, "Grafana/Jupyter changed the cache database"
            print("Cache database SHA-256 unchanged:", after, flush=True)
        finally:
            gate.rollback()


def grafana_checks():
    password = os.environ.get("GRAFANA_ADMIN_PASSWORD", "web-store-demo-only")
    admin = {"Authorization": "Basic " + base64.b64encode(("admin:" + password).encode()).decode()}
    status, source = http(GRAFANA + "/api/datasources/uid/store-cache", headers=admin)
    assert status == 200 and source["jsonData"]["pathOptions"] == "mode=ro", (status, source)
    assert source["jsonData"]["path"] == str(CACHE)
    status, health = http(GRAFANA + "/api/datasources/uid/store-cache/health", headers=admin)
    assert status == 200 and health["status"] == "OK", (status, health)
    print("Grafana data source:", health["message"], flush=True)
    # The dashboard and queries use anonymous Viewer access, not the admin credentials.
    status, dashboard = http(GRAFANA + "/api/dashboards/uid/web-store")
    assert status == 200 and dashboard["dashboard"]["title"] == "Web store", (status, dashboard)
    panels = dashboard["dashboard"]["panels"]
    assert len(panels) == 4 and any(p["title"] == "Cache freshness" for p in panels), "freshness panel is provisioned"
    now = int(time.time() * 1000)

    def query(targets):
        return http(GRAFANA + "/api/ds/query", {
            "from": str(now - 15 * 60_000), "to": str(now),
            "queries": [dict(target, intervalMs=60_000, maxDataPoints=1000) for target in targets]})

    for panel in panels:
        freshness_topics = set()
        status, result = query(panel["targets"])
        assert status == 200, (panel["title"], status, result)
        for target in panel["targets"]:
            answer = result["results"][target["refId"]]
            assert not answer.get("error"), answer
            count = sum(len(frame["data"]["values"][0]) for frame in answer["frames"] if frame["data"]["values"])
            assert count > 0, (panel["title"], answer)
            if panel["title"] == "Cache freshness":
                for frame in answer["frames"]:
                    for field, values in zip(frame["schema"]["fields"], frame["data"]["values"], strict=True):
                        assert field["name"] in FRESHNESS_TOPICS, field
                        assert values and all(isinstance(value, (int, float)) and value >= 0 for value in values), values
                        freshness_topics.add(field["name"])
                        print("Grafana", field["name"], "freshness:", values, "seconds", flush=True)
            print("Grafana", panel["title"], count, "rows", flush=True)
        if panel["title"] == "Cache freshness":
            assert freshness_topics == FRESHNESS_TOPICS, freshness_topics

    status, denied = query([{
        "refId": "write", "datasource": {"uid": "store-cache", "type": "frser-sqlite-datasource"},
        "queryText": 'CREATE TABLE "reader_write_probe" (value TEXT)', "timeColumns": [], "queryType": "table"}])
    error = denied.get("results", {}).get("write", {}).get("error", "")
    assert "readonly" in error.lower(), (status, denied)
    print("Grafana write refused:", error, flush=True)


def jupyter_checks(notebooks=Path("/notebooks")):
    status, kernel = http(JUPYTER + "/api/kernels", {"name": "python3"})
    assert status == 201, (status, kernel)
    kernel_url = JUPYTER + "/api/kernels/" + kernel["id"]
    try:
        session, message_id = str(uuid4()), str(uuid4())
        url = kernel_url.replace("http://", "ws://", 1) + "/channels?session_id=" + session
        command = ["jupyter", "nbconvert", "--to", "notebook", "--execute", str(notebooks / "web-store.ipynb"),
                   "--output", str(notebooks / "web-store.executed.ipynb"), "--ExecutePreprocessor.timeout=120"]
        code = f"""import subprocess
subprocess.run({command!r}, check=True)"""
        # Run nbconvert inside the Jupyter container through its standard kernel API.
        with closing(websocket.create_connection(url, origin=JUPYTER, timeout=180)) as channel:
            channel.send(json.dumps({
                "header": {"msg_id": message_id, "username": "demo-check", "session": session,
                           "msg_type": "execute_request", "version": "5.3"},
                "parent_header": {}, "metadata": {}, "channel": "shell",
                "content": {"code": code,
                            "silent": False, "store_history": False, "user_expressions": {}, "allow_stdin": False}}))
            while True:
                message = json.loads(channel.recv())
                if message.get("parent_header", {}).get("msg_id") != message_id:
                    continue
                if message["msg_type"] == "stream":
                    print(message["content"]["text"], end="", flush=True)
                if message["msg_type"] == "execute_reply":
                    assert message["content"]["status"] == "ok", message["content"]
                    break
        status, result = http(JUPYTER + "/api/contents/web-store.executed.ipynb")
        assert status == 200, (status, result)
        cells = [cell for cell in result["content"]["cells"] if cell["cell_type"] == "code"]
        assert cells and all(cell["execution_count"] is not None for cell in cells)
        outputs = [output for cell in cells for output in cell["outputs"]]
        assert not any(output["output_type"] == "error" for output in outputs), outputs
        charts = sum("image/png" in output.get("data", {}) for output in outputs)
        assert charts >= 2, "orders and revenue charts rendered"
        assert any("Write refused:" in "".join(output.get("text", [])) for output in outputs), "notebook refused its write"
        freshness = next((cell for cell in cells if cell.get("id") == "store-freshness"), None)
        assert freshness is not None, "notebook includes cache freshness"
        rendered = "\n".join("".join(output.get("data", {}).get("text/plain", [])) for output in freshness["outputs"])
        assert "age_seconds" in rendered and all(topic in rendered for topic in FRESHNESS_TOPICS), "freshness DataFrame contains all three topics"
        print("Jupyter freshness:\n" + rendered, flush=True)
        print("Jupyter nbconvert:", len(cells), "code cells executed,", charts, "charts; write refused", flush=True)
    finally:
        status, result = http(kernel_url, method="DELETE")
        assert status == 204, (status, result)


def main():
    zeppelin_checks()
    with unchanged_cache(CACHE):
        grafana_checks()
        jupyter_checks()
    print("Demo checks passed", flush=True)


if __name__ == "__main__":
    main()
