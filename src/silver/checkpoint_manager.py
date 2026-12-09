
import json
from pathlib import Path
import os


PROJECT_ROOT = Path(__file__).resolve().parents[2]

BRONZE_DIR = PROJECT_ROOT / "data/bronze/incremental"

CHECKPOINT_FILE = (
    PROJECT_ROOT / "data/checkpoints/processed_files.json"
)


def discover_bronze_files():
    """Discover Bronze JSONL batch files."""
    return sorted(BRONZE_DIR.glob("batch_*.jsonl"))


def load_checkpoint():
    """Load previously processed Bronze filenames."""

    if not CHECKPOINT_FILE.exists():
        return set()

    with CHECKPOINT_FILE.open("r") as f:
        checkpoint = json.load(f)

    return set(checkpoint["processed_files"])


def get_unprocessed_files():
    """Return Bronze files not yet in the checkpoint."""

    all_files = discover_bronze_files()
    processed_files = load_checkpoint()

    return [
        file
        for file in all_files
        if file.name not in processed_files
    ]


def save_checkpoint(processed_files):
    """Atomically save processed Bronze filenames."""

    CHECKPOINT_FILE.parent.mkdir(
        parents=True,
        exist_ok=True
    )

    temp_file = CHECKPOINT_FILE.with_suffix(".tmp")

    checkpoint_data = {
        "processed_files": sorted(processed_files)
    }

    try:
        with temp_file.open("w") as f:
            json.dump(checkpoint_data, f, indent=2)
            f.flush()
            os.fsync(f.fileno())

        # Atomically replace checkpoint file
        os.replace(temp_file, CHECKPOINT_FILE)

    finally:
        if temp_file.exists():
            temp_file.unlink()


if __name__ == "__main__":

    all_files = discover_bronze_files()
    processed_files = load_checkpoint()
    unprocessed_files = get_unprocessed_files()

    print(f"Total Bronze files: {len(all_files)}")
    print(f"Previously processed files: {len(processed_files)}")
    print(f"Unprocessed files: {len(unprocessed_files)}")

    for file in unprocessed_files:
        print(f"  NEW: {file.name}")
