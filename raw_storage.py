from pathlib import Path
from datetime import datetime, timezone
from uuid import uuid4

RAW_DIR = Path("data/bronze/openaq/measurements")


def save_raw_response(response, sensor_id):
    """Archive an API response without overwriting existing files."""

    if type(sensor_id) is not int or sensor_id <= 0:
        raise ValueError("Invalid sensor ID.")

    output_dir = RAW_DIR / f"sensor_id={sensor_id}"

    output_dir.mkdir(
        parents=True,
        exist_ok=True,
    )

    timestamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")

    unique_id = uuid4().hex[:12]

    file_path = output_dir / (f"{timestamp}_{unique_id}.json")

    with file_path.open("xb") as file:
        file.write(response.content)

    return file_path
