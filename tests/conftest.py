import os
import sys
import tempfile
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
_tmp = tempfile.mkdtemp(prefix="tracking-test-")
if not os.getenv("DATABASE_URL"):
    os.environ["DATABASE_URL"] = f"sqlite:///{_tmp}/test.db"


@pytest.fixture(scope="session")
def client():
    from fastapi.testclient import TestClient
    from app.main import app
    app.state.no_background = True          # tests drive the clock themselves
    with TestClient(app) as c:
        yield c


@pytest.fixture()
def fresh(client):
    from app.main import ENGINE
    assert client.post("/api/control/reset").json()["ok"]
    return client, ENGINE
