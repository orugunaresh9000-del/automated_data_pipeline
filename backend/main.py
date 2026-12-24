from fastapi import FastAPI
from fastapi.staticfiles import StaticFiles

from backend.modules.products import router as products_router
from backend.modules.pipeline_monitor import router as pipeline_router
from backend.modules.dashboard import router as dashboard_router
from backend.modules.kafka_monitoring import router as kafka_monitoring_router
from backend.modules.analytics import router as analytics_router
from backend.paths import FRONTEND_STATIC_DIR

app = FastAPI(
    title="Real-Time Data Pipeline",
    description="Data Pipeline Monitoring API",
    version="1.0"
)

# Register routers
app.include_router(products_router)
app.include_router(pipeline_router)
app.include_router(dashboard_router)
app.include_router(kafka_monitoring_router)
app.include_router(analytics_router)

# Serve dashboard static files
app.mount(
    "/dashboard-static",
    StaticFiles(directory=str(FRONTEND_STATIC_DIR)),
    name="dashboard-static"
)

@app.get("/status")
def status():
    return {"message": "Data pipeline is running"}