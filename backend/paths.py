from pathlib import Path


PROJECT_ROOT = Path(__file__).resolve().parent.parent
BACKEND_DIR = PROJECT_ROOT / "backend"
FRONTEND_STATIC_DIR = PROJECT_ROOT / "frontend" / "static"
DATA_DIR = BACKEND_DIR / "data"


def data_path(filename):
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    return DATA_DIR / filename
