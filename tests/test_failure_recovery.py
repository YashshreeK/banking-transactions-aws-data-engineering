
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch
from contextlib import ExitStack

from pyspark.sql import DataFrameWriter
from pyspark.sql.functions import sum as spark_sum

from src.silver import checkpoint_manager
from src.silver import run_incremental_pipeline as pipeline

from src.silver.transform_bronze_to_silver import (
    create_spark_session
)


PROJECT_ROOT = Path(__file__).resolve().parents[1]

TEST_ROOT = (
    PROJECT_ROOT / "data/test/failure_recovery"
)

TEST_BRONZE_PATH = TEST_ROOT / "bronze"


def main():

    # Create fresh output directories for every test run
    with TemporaryDirectory(
        prefix="recovery_",
        dir=TEST_ROOT
    ) as temp_dir:

        test_output = Path(temp_dir)

        test_silver_path = test_output / "silver"
        test_quarantine_path = test_output / "quarantine"
        test_audit_path = test_output / "audit"

        test_checkpoint = (
            test_output
            / "checkpoints/processed_files.json"
        )

        original_parquet = DataFrameWriter.parquet

        # Simulate failure during Batch 002 quarantine write
        def simulated_parquet_failure(
            writer, path, *args, **kwargs
        ):

            failure_path = (
                test_quarantine_path / "batch_002"
            )

            if Path(path) == failure_path:

                raise RuntimeError(
                    "SIMULATED_QUARANTINE_FAILURE"
                )

            return original_parquet(
                writer, path, *args, **kwargs
            )

        # Redirect all pipeline paths to isolated test paths
        with ExitStack() as stack:

            stack.enter_context(
                patch.object(
                    checkpoint_manager,
                    "BRONZE_DIR",
                    TEST_BRONZE_PATH
                )
            )

            stack.enter_context(
                patch.object(
                    checkpoint_manager,
                    "CHECKPOINT_FILE",
                    test_checkpoint
                )
            )

            stack.enter_context(
                patch.object(
                    pipeline,
                    "SILVER_PATH",
                    test_silver_path
                )
            )

            stack.enter_context(
                patch.object(
                    pipeline,
                    "QUARANTINE_PATH",
                    test_quarantine_path
                )
            )

            stack.enter_context(
                patch.object(
                    pipeline,
                    "AUDIT_PATH",
                    test_audit_path
                )
            )

            # PHASE 1: Execute with simulated failure
            print("\n===== PHASE 1: SIMULATE FAILURE =====")

            failure_detected = False

            with patch.object(
                DataFrameWriter,
                "parquet",
                simulated_parquet_failure
            ):

                try:

                    pipeline.main()

                except RuntimeError as error:

                    if str(error) != (
                        "SIMULATED_QUARANTINE_FAILURE"
                    ):
                        raise

                    failure_detected = True

                    print(
                        "Expected simulated failure detected"
                    )

            assert failure_detected, (
                "Expected failure did not occur"
            )

            # Validate checkpoint after failure
            processed_files = (
                checkpoint_manager.load_checkpoint()
            )

            print("\n===== STATE AFTER FAILURE =====")

            print("Checkpoint:", processed_files)

            assert processed_files == {
                "batch_001.jsonl"
            }

            # Batch 002 Silver should physically exist
            assert (
                test_silver_path / "batch_002"
            ).is_dir()

            # Batch 002 quarantine and audit should not exist
            assert not (
                test_quarantine_path / "batch_002"
            ).exists()

            assert not (
                test_audit_path / "batch_002"
            ).exists()

            print("Batch 002 Silver exists: True")
            print("Batch 002 Quarantine exists: False")
            print("Batch 002 Audit exists: False")
            print("Batch 002 committed: False")

            spark = create_spark_session()

            try:

                physical_silver_count = (
                    spark.read.parquet(
                        str(test_silver_path / "batch_001"),
                        str(test_silver_path / "batch_002")
                    ).count()
                )

                committed_silver_count = (
                    spark.read.parquet(
                        str(test_silver_path / "batch_001")
                    ).count()
                )

                print(
                    "Physical Silver records:",
                    physical_silver_count
                )

                print(
                    "Committed Silver records:",
                    committed_silver_count
                )

                assert physical_silver_count == 3955
                assert committed_silver_count == 1984

            finally:

                spark.stop()

            print("FAILURE STATE VALIDATION: PASSED")

            # PHASE 2: Restart without simulated failure
            print("\n===== PHASE 2: RESTART PIPELINE =====")

            pipeline.main()

            processed_files = (
                checkpoint_manager.load_checkpoint()
            )

            assert processed_files == {
                "batch_001.jsonl",
                "batch_002.jsonl"
            }

            print("Checkpoint recovery: PASSED")

            # PHASE 3: Validate recovered data
            print("\n===== PHASE 3: VALIDATE RECOVERY =====")

            spark = create_spark_session()

            try:

                batch_names = [
                    Path(filename).stem
                    for filename in sorted(processed_files)
                ]

                silver_df = spark.read.parquet(
                    *[
                        str(test_silver_path / name)
                        for name in batch_names
                    ]
                )

                quarantine_df = spark.read.parquet(
                    *[
                        str(test_quarantine_path / name)
                        for name in batch_names
                    ]
                )

                audit_df = spark.read.parquet(
                    *[
                        str(test_audit_path / name)
                        for name in batch_names
                    ]
                )

                silver_count = silver_df.count()

                unique_event_count = (
                    silver_df
                    .select("event_id")
                    .distinct()
                    .count()
                )

                quarantine_count = quarantine_df.count()

                duplicate_count = (
                    audit_df
                    .agg(spark_sum("duplicate_count"))
                    .first()[0] or 0
                )

                bronze_count = spark.read.json(
                    [
                        str(TEST_BRONZE_PATH / filename)
                        for filename in sorted(processed_files)
                    ]
                ).count()

                total_accounted = (
                    silver_count
                    + quarantine_count
                    + duplicate_count
                )

                print("Bronze records:", bronze_count)
                print("Silver records:", silver_count)
                print("Unique event IDs:", unique_event_count)
                print("Quarantine records:", quarantine_count)
                print("Duplicate deliveries:", duplicate_count)
                print("Total accounted:", total_accounted)

                assert bronze_count == 4000
                assert silver_count == 3955
                assert unique_event_count == 3955
                assert quarantine_count == 16
                assert duplicate_count == 29
                assert bronze_count == total_accounted

                print("Recovery reconciliation: PASSED")
                print("Silver uniqueness: PASSED")

            finally:

                spark.stop()

            # PHASE 4: Verify no pending files remain
            print("\n===== PHASE 4: IDEMPOTENCY =====")

            assert not (
                checkpoint_manager.get_unprocessed_files()
            )

            pipeline.main()

            print("Idempotency validation: PASSED")

        print("\n===== FAILURE RECOVERY TEST: PASSED =====")


if __name__ == "__main__":
    main()
