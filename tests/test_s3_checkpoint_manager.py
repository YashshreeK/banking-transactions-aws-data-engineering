
from src.aws.config import get_config

from src.aws.s3_checkpoint_manager import (
    S3CheckpointManager
)


def test_mode(mode):

    print(f"\n===== {mode.upper()} MODE =====")

    config = get_config(mode)

    manager = S3CheckpointManager(config)

    all_files = manager.discover_bronze_files()

    processed_files = manager.load_checkpoint()

    pending_files = manager.get_unprocessed_files()

    print("Bronze prefix:", config["bronze_prefix"])

    print("Checkpoint:", config["checkpoint_key"])

    print("Discovered files:", len(all_files))

    print("Processed files:", len(processed_files))

    print("Pending files:", len(pending_files))

    for key in pending_files:

        print("\nObject key:", key)

        print("Batch ID:", manager.get_batch_id(key))

        print("S3 URI:", manager.get_s3_uri(key))

    assert set(pending_files) == (
        set(all_files) - processed_files
    )

    print(f"\n{mode.upper()} MODE: PASSED")


if __name__ == "__main__":

    test_mode("test")

    test_mode("streaming")

    print("\n===== S3 CHECKPOINT TEST COMPLETE =====")
