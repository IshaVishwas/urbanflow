"""Discover active NYC DOT traffic speed links from Socrata and write configs/links_active.yaml."""

from __future__ import annotations

import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import yaml

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from urbanflow.config import load_config  # noqa: E402
from urbanflow.ingestion.socrata_client import SocrataClient  # noqa: E402

WINDOW_START = "2026-11-01T00:00:00"
WINDOW_END = "2026-11-30T23:59:59.999"
EXPECTED_ROWS_PER_MONTH = 288 * 30  # 8,640
MIN_TOTAL_ROWS_RATIO = 0.70
MIN_VALID_SHARE = 0.50


def main() -> int:
    project_root = Path.cwd().resolve()
    cfg = load_config(project_root=project_root)

    params = {
        "$select": (
            "link_id, "
            "count(*) AS total_rows, "
            "sum(case(status = '0', 1, true, 0)) AS valid_rows, "
            "max(borough) AS borough, "
            "max(link_name) AS link_name"
        ),
        "$where": f"data_as_of >= '{WINDOW_START}' AND data_as_of <= '{WINDOW_END}'",
        "$group": "link_id",
        "$limit": 5000,
    }

    with SocrataClient(cfg.source, app_token=cfg.app_token) as client:
        raw_rows = client.query(params)

    min_total_rows = int(EXPECTED_ROWS_PER_MONTH * MIN_TOTAL_ROWS_RATIO)
    kept: list[dict[str, Any]] = []

    for row in raw_rows:
        link_id = str(row.get("link_id") or "").strip()
        if not link_id:
            continue
        total_rows = int(row.get("total_rows") or 0)
        valid_rows = int(row.get("valid_rows") or 0)
        valid_share = (valid_rows / total_rows) if total_rows > 0 else 0.0

        if total_rows >= min_total_rows and valid_share >= MIN_VALID_SHARE:
            kept.append(
                {
                    "link_id": link_id,
                    "borough": row.get("borough"),
                    "link_name": row.get("link_name"),
                    "total_rows": total_rows,
                    "valid_rows": valid_rows,
                    "valid_share": round(valid_share, 4),
                }
            )

    kept.sort(key=lambda item: item["valid_rows"], reverse=True)

    payload = {
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "selection_rules": {
            "window_start": WINDOW_START,
            "window_end": WINDOW_END,
            "expected_rows_per_month": EXPECTED_ROWS_PER_MONTH,
            "min_total_rows_ratio": MIN_TOTAL_ROWS_RATIO,
            "min_total_rows": min_total_rows,
            "min_valid_share": MIN_VALID_SHARE,
        },
        "links": kept,
    }

    out_path = project_root / "configs" / "links_active.yaml"
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(yaml.safe_dump(payload, sort_keys=False), encoding="utf-8")

    print(f"Found {len(raw_rows)} total links; kept {len(kept)} active links -> {out_path.relative_to(project_root).as_posix()}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
