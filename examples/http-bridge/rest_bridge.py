"""Zero-dependency reference bridge adapting a paginated SaaS REST API to ZeroCDC's HTTP contract.

Usage:
    UPSTREAM_BASE=https://api.example.com BRIDGE_LINEAGE=saas:merchants:v1 python3 examples/http-bridge/rest_bridge.py
"""
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from urllib import error, parse, request

UPSTREAM_BASE = os.environ.get("UPSTREAM_BASE", "http://127.0.0.1:9000").rstrip("/")
LINEAGE = os.environ.get("BRIDGE_LINEAGE", "saas:merchants:v1")
TABLE = "saas.merchants"
MAX_PAGE_ROWS = 200
LISTEN_HOST = os.environ.get("LISTEN_HOST", "127.0.0.1")
LISTEN_PORT = int(os.environ.get("LISTEN_PORT", "8088"))


def fetch_upstream(path, query=None):
    url = f"{UPSTREAM_BASE}{path}"
    if query:
        url = f"{url}?{parse.urlencode(query)}"
    req = request.Request(url, headers={"Accept": "application/json"})
    try:
        with request.urlopen(req, timeout=15) as resp:
            return resp.status, dict(resp.headers), json.loads(resp.read().decode("utf-8"))
    except error.HTTPError as exc:
        body = exc.read() or b'{"error":"upstream_http_error"}'
        return exc.code, dict(exc.headers), json.loads(body.decode("utf-8"))


def send_json(handler, status, payload, retry_after=None):
    raw = json.dumps(payload).encode("utf-8")
    handler.send_response(status)
    handler.send_header("Content-Type", "application/json")
    handler.send_header("Content-Length", str(len(raw)))
    if retry_after is not None:
        handler.send_header("Retry-After", str(retry_after))
    handler.end_headers()
    handler.wfile.write(raw)


def filter_bounds(rows, after, high):
    out = [r for r in rows if (after is None or r["id"] > after) and (high is None or r["id"] <= high)]
    return sorted(out, key=lambda r: r["id"])


class BridgeHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        parsed = parse.urlparse(self.path)
        params = parse.parse_qs(parsed.query)
        if parsed.path == f"/{TABLE}/meta":
            return send_json(self, 200, {
                "lineage": LINEAGE,
                "key": "id",
                "snapshot_atomic_lookup": False,
                "max_page_rows": MAX_PAGE_ROWS,
                "columns": {"id": "int", "status": "text"},
            })
        if parsed.path not in (f"/{TABLE}/upper", f"/{TABLE}/page"):
            return send_json(self, 404, {"error": "not_found"})

        after = int(params["after"][0]) if "after" in params else None
        high = int(params["high"][0]) if "high" in params else None
        limit = min(int(params.get("limit", [str(MAX_PAGE_ROWS)])[0]), MAX_PAGE_ROWS)
        query = {"limit": limit}
        if after is not None:
            query["after"] = after
        status, headers, body = fetch_upstream("/merchants", query)
        if status == 429:
            return send_json(self, 429, body, retry_after=headers.get("Retry-After", "5"))
        if status != 200:
            return send_json(self, status, body)

        rows = filter_bounds(body.get("items", []), after, high)
        if parsed.path == f"/{TABLE}/upper":
            return send_json(self, 200, {"lineage": LINEAGE, "upper": rows[-1]["id"] if rows else None})
        page = rows[:limit]
        complete = not body.get("has_more", False) and len(page) < limit
        return send_json(self, 200, {"lineage": LINEAGE, "rows": page, "complete": complete or len(page) == limit})

    def do_POST(self):
        parsed = parse.urlparse(self.path)
        if parsed.path != f"/{TABLE}/lookup":
            return send_json(self, 404, {"error": "not_found"})
        length = int(self.headers.get("Content-Length", "0"))
        keys = json.loads(self.rfile.read(length).decode("utf-8")).get("keys", [])
        status, headers, body = fetch_upstream("/merchants", {"limit": 1})
        if status == 429:
            return send_json(self, 429, body, retry_after=headers.get("Retry-After", "5"))
        if status != 200:
            return send_json(self, status, body)
        nonempty = bool(body.get("items"))
        rows = []
        for key in keys:
            st, hdrs, item = fetch_upstream(f"/merchants/{key}")
            if st == 429:
                return send_json(self, 429, item, retry_after=hdrs.get("Retry-After", "5"))
            if st == 200:
                rows.append({"id": item["id"], "status": item.get("status")})
            elif st != 404:
                return send_json(self, st, item)
        return send_json(self, 200, {
            "lineage": LINEAGE,
            "snapshot_atomic": False,
            "complete": True,
            "nonempty": nonempty,
            "rows": rows,
        })

    def log_message(self, _fmt, *_args):
        return


if __name__ == "__main__":
    ThreadingHTTPServer((LISTEN_HOST, LISTEN_PORT), BridgeHandler).serve_forever()
