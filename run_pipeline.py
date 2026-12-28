import argparse

from src.pipeline import run_pipeline


def main() -> None:
    parser = argparse.ArgumentParser(description="Run MetroMart ETL pipeline")
    parser.add_argument(
        "--force",
        action="store_true",
        help="Reprocess files even if they are in the ingestion ledger",
    )
    args = parser.parse_args()
    run_pipeline(force=args.force)


if __name__ == "__main__":
    main()

