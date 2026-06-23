"""
Main job runner for Phase 5 data quality validation.

This job validates staging and marts tables and writes
results to audit.dq_validation_results.
"""

from src.utils.spark import get_spark_session
from src.config.dq_rules import DQ_RULES
from src.quality.dq_validator import run_dq_pipeline


def main():
    """
    Run the Phase 5 data quality validation pipeline.
    """

    spark = get_spark_session("Olist Phase 5 Data Quality Pipeline")

    results_df = run_dq_pipeline(
        spark=spark,
        dq_rules=DQ_RULES
    )

    print("Phase 5 data quality summary:")
    results_df.show(truncate=False)

    return results_df


if __name__ == "__main__":
    main()