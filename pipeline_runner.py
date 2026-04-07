from datetime import datetime
import runpy
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent

STAGES = [
    ("Bronze", "01_bronze.py"),
    ("Silver", "02_silver.py"),
    ("Gold", "03_gold.py"),
]


def _ts() -> str:
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")


def run_pipeline() -> None:
    for stage_name, stage_file in STAGES:
        stage_path = BASE_DIR / stage_file
        print(f"[{_ts()}] INICIO {stage_name} ({stage_file})")
        try:
            runpy.run_path(str(stage_path), run_name="__main__")
            print(f"[{_ts()}] FIM {stage_name}")
        except Exception as exc:
            print(f"[{_ts()}] ERRO {stage_name}: {exc}")


if __name__ == "__main__":
    run_pipeline()
