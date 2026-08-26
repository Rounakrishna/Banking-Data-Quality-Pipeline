"""
Entry point. Run this after generating sample data:

    python scripts/generate_sample_data.py
    python run_pipeline.py
"""

from src.pipeline import run_pipeline

if __name__ == "__main__":
    report = run_pipeline("config/pipeline_config.yaml")

    print("\n=== Reconciliation Report ===")
    print(f"Source records:   {report.source_count}")
    print(f"Target (curated): {report.target_count}")
    for reason, count in report.reject_counts.items():
        print(f"  Rejected [{reason}]: {count}")
    print(f"Balanced: {report.is_balanced}")
    print("\nOutputs written to data/output/")
