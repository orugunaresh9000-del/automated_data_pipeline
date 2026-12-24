from fastapi.testclient import TestClient
from backend.main import app

client = TestClient(app)


def test_api_status():
    response = client.get("/status")

    assert response.status_code == 200
    assert response.json() == {
        "message": "Data pipeline is running"
    }

def test_products_endpoint():
    response = client.get("/products")

    assert response.status_code == 200

    data = response.json()

    assert isinstance(data, dict)
    assert "total_products" in data
    assert "products" in data
    assert isinstance(data["products"], list)

def test_pipeline_status():
    response = client.get("/pipeline/status")

    assert response.status_code == 200
    data = response.json()

    assert data["api_status"] == "running"
    assert data["database_status"] == "connected"
    assert isinstance(data["total_products"], int)
    assert data["total_products"] >= 0


def test_settings_page_is_removed_from_spa_and_static_routes():
    index = client.get("/").text
    script = client.get("/dashboard-static/script.js").text

    assert 'data-section="settings"' not in index
    assert 'settings: {' not in script
    assert 'case "settings"' not in script
    assert client.get(
        "/dashboard-static/pages/settings.html"
    ).status_code == 404
    assert client.get("/dashboard-static/settings.html").status_code == 404