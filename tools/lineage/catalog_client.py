"""The loopback-only OpenMetadata API used by the settlement catalog."""
import base64
from datetime import datetime, timezone
import json
from urllib.error import HTTPError
from urllib.request import Request, urlopen


ROOT = "http://127.0.0.1:8585/api/v1"
PIPELINE_SERVICE = "jammy_airflow_evidence"
SETTINGS = "system/settings"
PRODUCER = "https://github.com/cloud4-final/jammy-airflow"
SCHEMA = "https://openlineage.io/spec/2-0-2/OpenLineage.json#/$defs/RunEvent"


class CatalogHTTPError(RuntimeError):
    def __init__(self, route, status):
        super().__init__(f"Catalog {route}: HTTP {status}")
        self.status = status


class Catalog:
    def __init__(self, email, password):
        self.token = None
        encoded = base64.b64encode(password.encode()).decode()
        self.token = self.call("POST", "users/login", {"email": email, "password": encoded})["accessToken"]

    def call(self, method, route, body=None):
        payload = None if body is None else json.dumps(body).encode()
        headers = {"Content-Type": "application/json", "Accept": "application/json"}
        if self.token:
            headers["Authorization"] = "Bearer " + self.token
        request = Request(f"{ROOT}/{route}", data=payload, method=method, headers=headers)
        try:
            with urlopen(request, timeout=15) as response:
                raw = response.read()
                return json.loads(raw) if raw else {}
        except HTTPError as error:
            raise CatalogHTTPError(route, error.code) from None

    def put(self, route, **body):
        return self.call("PUT", route, body)


def complete_event(run_id, inputs, outputs):
    return {
        "eventType": "COMPLETE",
        "eventTime": datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z"),
        "producer": PRODUCER, "schemaURL": SCHEMA, "run": {"runId": run_id},
        "job": {"namespace": PIPELINE_SERVICE, "name": "b1_settlement"},
        "inputs": inputs, "outputs": outputs,
    }
