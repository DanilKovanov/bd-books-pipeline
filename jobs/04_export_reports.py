import os
import glob
import shutil
import argparse
from typing import Optional
from jobs.spark_session import make_spark

WAREHOUSE_REPORTS = os.environ.get("WAREHOUSE_REPORTS", "/warehouse/reports")
LOCAL_REPORTS = os.environ.get("LOCAL_REPORTS", "/workspace/out/reports")
DB = os.environ.get("HIVE_DB", "books")


def pick_part_csv(dir_path: str) -> Optional[str]:
    files = sorted(glob.glob(os.path.join(dir_path, "part-*.csv")))
    return files[0] if files else None


def export_one(src_dir: str, dst_dir: str, filename: str):
    os.makedirs(dst_dir, exist_ok=True)
    src_csv = pick_part_csv(src_dir)
    if not src_csv:
        raise FileNotFoundError(f"No part-*.csv in {src_dir}")
    shutil.copy2(src_csv, os.path.join(dst_dir, filename))


def main(run_id: str):
    src_root = os.path.join(WAREHOUSE_REPORTS, run_id)
    dst_root = os.path.join(LOCAL_REPORTS, run_id)

    # Summary
    export_one(os.path.join(src_root, "A", "dataset_summary_csv"), os.path.join(dst_root, "Summary", "dataset_summary_csv"), "dataset_summary.csv")
    export_one(os.path.join(src_root, "A", "ratings_distribution_csv"), os.path.join(dst_root, "Summary", "ratings_distribution_csv"), "ratings_distribution.csv")

    # Reports
    export_one(os.path.join(src_root, "B", "top_books_csv"), os.path.join(dst_root, "Reports", "top_books_csv"), "top_books.csv")
    export_one(os.path.join(src_root, "B", "top_users_csv"), os.path.join(dst_root, "Reports", "top_users_csv"), "top_users.csv")
    export_one(os.path.join(src_root, "B", "sample_recommendations_csv"), os.path.join(dst_root, "Reports", "sample_recommendations_csv"), "sample_recommendations.csv")

    spark = make_spark(app_name=f"delete_{run_id}")
    spark.sql(f"DROP TABLE IF EXISTS {DB}.ratings_raw")
    spark.sql(f"DROP TABLE IF EXISTS {DB}.ratings_clean")
    spark.sql(f"DROP DATABASE IF EXISTS {DB} CASCADE")
    spark.stop()


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--run-id", default=os.environ.get("RUN_ID"))
    args = ap.parse_args()
    if not args.run_id:
        raise SystemExit("RUN_ID required")
    main(args.run_id)