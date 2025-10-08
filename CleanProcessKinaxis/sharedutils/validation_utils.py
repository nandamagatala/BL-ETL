from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from datetime import datetime, timezone
import sys

sys.path.append("/Workspace/Repos/kinaxis_consultor1@be-liv-externos.com/DBCleanProcessBelivDataDev/CleanProcessKinaxis/sharedutils")
from Execution_Logger import ExecutionLogger


class ValidationUtils:
    def __init__(self, spark, globallog, env_mode, batch_execution_id, workflow_name):
        self.spark = spark
        self.globallog = globallog
        self.env_mode = env_mode
        self.batch_execution_id = batch_execution_id
        self.workflow_name = workflow_name
        self.logger = ExecutionLogger(spark, env_mode, globallog)

    def _handle_failure(
        self,
        df: DataFrame,
        event_code: str,
        error_message: str,
        task_execution_id: str,
        workflow_execution_id: str,
        table_name: str,
        column_names: list,
        record_payload: dict,
        error_type: str = "error"  # new argument: "warning" or "error"
        ):
        """Logs error/warning, writes to event log and handles workflow accordingly."""

        event_time = datetime.now(timezone.utc)
        self.globallog.info(
            f"[HANDLE_FAILURE] Start logging | table={table_name}, task={task_execution_id}, event={event_code}, type={error_type}",
            ignore=False
        )

        # log data event
        try:
            self.globallog.info("[HANDLE_FAILURE] Logging data event...", ignore=False)
            self.logger.log_data_event(
                event_code=event_code,
                task_execution_id=task_execution_id or "N/A",
                table_name=table_name,
                column_name=",".join(column_names) if column_names else "*",
                record_payload=record_payload,
                event_time=event_time,
                error_message=error_message
            )
            self.globallog.info("[HANDLE_FAILURE] Data event logged successfully", ignore=False)
        except Exception as e:
            self.globallog.info(f"[HANDLE_FAILURE] Failed to log data event: {str(e)}", ignore=False)

        # If it's a warning, stop here → log and move on
        if error_type.lower() == "warning":
            self.globallog.info(
                f"[HANDLE_FAILURE] Warning logged for {table_name}. Not failing pipeline.",
                ignore=False
            )
            return  # <-- no failure, just return

        # If it's an error, continue logging workflow/task failures
        try:
            self.globallog.info("[HANDLE_FAILURE] Logging workflow task failure...", ignore=False)
            self.logger.log_task_execution_failure(
                task_execution_id=task_execution_id,
                error_message=error_message,
                end_time=event_time
            )
            self.globallog.info("[HANDLE_FAILURE] Workflow task failure logged successfully", ignore=False)
        except Exception as e:
            self.globallog.info(f"[HANDLE_FAILURE] Failed to log workflow task failure: {str(e)}", ignore=False)

        try:
            self.globallog.info("[HANDLE_FAILURE] Logging workflow failure...", ignore=False)
            self.logger.log_workflow_execution_failure(
                batch_execution_id=self.batch_execution_id,
                workflow_execution_id=workflow_execution_id,
                error_message=error_message,
                end_time=event_time
            )
            self.globallog.info("[HANDLE_FAILURE] Workflow failure logged successfully", ignore=False)
        except Exception as e:
            self.globallog.info(f"[HANDLE_FAILURE] Failed to log workflow failure: {str(e)}", ignore=False)

        # Final exit
        self.globallog.error(
            f"[HANDLE_FAILURE] Final error (will exit): EventCode={event_code} Table={table_name} "
            f"Task={task_execution_id} Columns={column_names} Payload={record_payload} Error={error_message}",
            ignore=False
        )

        raise Exception(error_message)  # backup raise


    def check_duplicates(
        self,
        df: DataFrame,
        key_columns: list,
        task_execution_id: str,
        workflow_execution_id: str,
        table_name: str
    ) -> DataFrame:
        """
        Checks for duplicate rows based on key_columns.
        If duplicates found, logs error & fails workflow with:
          - event_code
          - columns used
          - sample record payload
        Returns df if valid.
        """
        self.globallog.info(f"[CHECK_DUPLICATES] Running duplicate check on {table_name} using keys {key_columns}", ignore=False)

        dup_groups = (
            df.groupBy([F.col(c) for c in key_columns])
              .count()
              .filter(F.col("count") > 1)
        )

        dup_count = dup_groups.count()
        self.globallog.info(f"[CHECK_DUPLICATES] Duplicate count = {dup_count}", ignore=False)

        if dup_count > 0:
            # get a sample duplicate group key
            sample_keys = dup_groups.limit(1).collect()
            sample_key_values = {}
            if sample_keys:
                row = sample_keys[0]
                for c in key_columns:
                    sample_key_values[c] = row[c] if c in row else None

            # get a sample full record matching those keys
            if sample_key_values:
                # build a combined condition expression
                cond_expr = None
                for c in key_columns:
                    expr = (F.col(c) == sample_key_values[c])
                    cond_expr = expr if cond_expr is None else (cond_expr & expr)

                if cond_expr is not None:
                    sample_list = df.filter(cond_expr).limit(1).toPandas().to_dict(orient="records")
                    if sample_list:
                        sample_payload = sample_list[0]

            error_message = f"Duplicate check failed: {dup_count} duplicate groups found on keys {key_columns} in {table_name}"
            event_code = "ERR_DUPLICATES"

            self._handle_failure(
                df=df,
                event_code=event_code,
                error_message=error_message,
                task_execution_id=task_execution_id,
                workflow_execution_id=workflow_execution_id,
                table_name=table_name,
                column_names=key_columns,
                record_payload=sample_payload
            )

        self.globallog.info(f"[CHECK_DUPLICATES] Passed. No duplicates found on {key_columns} for {table_name}", ignore=False)
        return df
        
        
    def check_reference_and_fail(
        self,
        df: DataFrame,
        df_cols: list,
        ref_table_name: str,
        table_cols: list,
        task_execution_id: str,
        workflow_execution_id: str,
        table_name: str
    ) -> DataFrame:
            """
            Validates that for every row in df, the tuple (df_cols) exists in ref_table (table_cols).
            If any missing references, logs error + fails.
            Returns df if all pass.
            """
            # Log start
            self.globallog.info(
                f"[CHECK_REFERENCE] Validating reference from df columns {df_cols} to table {ref_table_name} columns {table_cols} for {table_name}",
                ignore=False
            )

            # Load reference table
            ref_df = self.spark.table(ref_table_name).select(*table_cols).distinct()

            # Rename ref_table columns to match df_cols
            rename_map = {src: tgt for src, tgt in zip(table_cols, df_cols) if src != tgt}
            for src_col, tgt_col in rename_map.items():
                ref_df = ref_df.withColumnRenamed(src_col, tgt_col)

            # --- Prefix columns to avoid ambiguity ---
            df_prefixed = df.select([F.col(c).alias(f"df_{c}") for c in df.columns])
            ref_prefixed = ref_df.select([F.col(c).alias(f"ref_{c}") for c in ref_df.columns])

            # Case-insensitive join conditions
            join_cond = [
                F.lower(F.col(f"df_{c}")) == F.lower(F.col(f"ref_{c}")) for c in df_cols
            ]

            # Detect mismatches using left_anti join
            mismatch_prefixed = df_prefixed.join(ref_prefixed, on=join_cond, how="left_anti")

            # Map back to original df columns for sampling
            mismatch_count = mismatch_prefixed.count()
            self.globallog.info(f"[CHECK_REFERENCE] Mismatch count = {mismatch_count}", ignore=False)

            if mismatch_count > 0:
                # Sample record for logging
                sample_payload = {}
                sample_row = mismatch_prefixed.limit(1).toPandas().to_dict(orient="records")
                if sample_row:
                    # map prefixed keys back to original names
                    sample_payload = {k.replace("df_", ""): v for k, v in sample_row[0].items()}

                event_code = "ERR_REFERENCE"
                error_message = (
                    f"Reference check failed: {mismatch_count} rows in {table_name} have no matching values in reference table {ref_table_name} "
                    f"for columns mapping {list(zip(df_cols, table_cols))}"
                )

                # Call failure handler
                self._handle_failure(
                    df=df,
                    event_code=event_code,
                    error_message=error_message,
                    task_execution_id=task_execution_id,
                    workflow_execution_id=workflow_execution_id,
                    table_name=table_name,
                    column_names=df_cols,
                    record_payload=sample_payload
                )

            # Success case
            self.globallog.info(
                f"[CHECK_REFERENCE] All references valid for {table_name} against {ref_table_name}",
                ignore=False
            )
            return df

    
    
    def validate_business_rule(
        self,
        df: DataFrame,
        df_cols,
        rule_expr,
        rule_name: str,
        task_execution_id: str,
        workflow_execution_id: str,
        table_name: str,
        event_code: str = "ERR_9999"
    ) -> DataFrame:
        """
        Generic business rule validator.
        rule_expr: Spark SQL Column (e.g. F.col("safety_stock") == 0)
        rule_name: Human readable name for the rule
        """
        self.globallog.info(f"[BUSINESS_RULE] Checking rule: {rule_name} on {table_name}", ignore=False)

        # filter violations
        violations = df.filter(rule_expr)

        count = violations.count()
        if count > 0:
            sample_payload = violations.limit(1).toPandas().to_dict(orient="records")[0]
            error_message = f"Business rule violation: {rule_name} | {count} rows failed in {table_name}"
            self._handle_failure(
                df=df,
                event_code=event_code,
                error_message=error_message,
                task_execution_id=task_execution_id,
                workflow_execution_id=workflow_execution_id,
                table_name=table_name,
                column_names=df_cols,
                record_payload=sample_payload,
                error_type = "warning"
            )
        else:
            self.globallog.info(f"[BUSINESS_RULE] Passed: {rule_name} on {table_name}", ignore=False)

        return df


    def check_reference_and_filter(
        self,
        df: DataFrame,
        df_cols: list,
        ref_table_name: str,
        table_cols: list,
        task_execution_id: str,
        workflow_execution_id: str,
        table_name: str
    ) -> DataFrame:
        """
        Case-insensitive reference validation:
        - Validates that tuples in df (df_cols) exist in ref_table (table_cols)
        - Logs a warning if missing
        - Returns filtered df (only valid records)
        - Avoids column ambiguity
        """

        self.globallog.info(
            f"[CHECK_REFERENCE] Validating references between {table_name} ({df_cols}) "
            f"and {ref_table_name} ({table_cols})", ignore=False
        )

        # Load and prepare reference table
        ref_df = self.spark.table(ref_table_name).select(*table_cols).distinct()

        # Rename ref_table columns to match df columns (for mapping)
        rename_map = {src: tgt for src, tgt in zip(table_cols, df_cols) if src != tgt}
        for src_col, tgt_col in rename_map.items():
            ref_df = ref_df.withColumnRenamed(src_col, tgt_col)

        # Prefix columns to avoid ambiguity
        df_prefixed = df.select([F.col(c).alias(f"df_{c}") for c in df.columns])
        ref_prefixed = ref_df.select([F.col(c).alias(f"ref_{c}") for c in ref_df.columns])

        # Create normalized (lowercase) join condition for each key column
        join_cond = [
            F.lower(F.col(f"df_{c}")) == F.lower(F.col(f"ref_{c}")) for c in df_cols
        ]

        # Identify rows missing in reference (left_anti join)
        mismatch_df = df_prefixed.join(ref_prefixed, on=join_cond, how="left_anti")
        mismatch_count = mismatch_df.count()

        if mismatch_count > 0:
            total_count = df.count()

            # Case-insensitive inner join (valid rows)
            filtered_df = (
                df_prefixed.join(ref_prefixed, on=join_cond, how="inner")
                .select([F.col(f"df_{c}").alias(c) for c in df.columns])  # keep only df columns
            )

            filtered_count = filtered_df.count()

            self.globallog.info(
                f"[CHECK_REFERENCE][WARNING] {mismatch_count} of {total_count} rows in {table_name} "
                f"did not match references in {ref_table_name}. Filtered DataFrame has {filtered_count} valid rows.",
                ignore=False
            )

            # Log a sample mismatched record
            sample_payload = {}
            sample_row = mismatch_df.limit(1).toPandas().to_dict(orient="records")
            if sample_row:
                sample_payload = sample_row[0]

            self.logger.log_data_event(
                event_code="WARN_REFERENCE_MISMATCH",
                task_execution_id=task_execution_id or "N/A",
                table_name=table_name,
                column_name=",".join(df_cols),
                record_payload=sample_payload,
                event_time=datetime.now(timezone.utc),
                error_message=f"{mismatch_count} rows filtered due to missing reference in {ref_table_name}"
            )

            return filtered_df

        # Success case
        self.globallog.info(
            f"[CHECK_REFERENCE] All {df.count()} rows in {table_name} "
            f"have valid references in {ref_table_name}",
            ignore=False
        )
        return df


    def check_reference(
        self,
        df: DataFrame,
        df_cols: list,
        ref_table_name: str,
        table_cols: list,
        task_execution_id: str,
        workflow_execution_id: str,
        table_name: str,
        report_type: str = "error",  # "error" or "warning"
        filter_rows: bool = False    # True → filter mismatched rows, False → keep all
    ) -> DataFrame:
        """
        Unified reference validation function (case-insensitive).

        Parameters:
            df: Spark DataFrame to validate
            df_cols: list of columns from df to check references for
            ref_table_name: name of reference table in Spark catalog
            table_cols: list of corresponding columns in reference table
            task_execution_id, workflow_execution_id: tracking IDs
            table_name: name of the source table for logging
            report_type: "error" (fail on mismatch) or "warning" (log & continue)
            filter_rows: if True, filters out invalid rows when report_type="warning"

        Behavior:
            - Validates that (df_cols) tuples exist in reference table (table_cols)
            - Case-insensitive join comparison
            - Avoids column ambiguity via prefixes
            - Supports three modes:
                1. error → fail if mismatch
                2. warning + filter_rows=True → warn and filter invalid rows
                3. warning + filter_rows=False → warn and keep all rows
        """

        # Log start
        self.globallog.info(
            f"[CHECK_REFERENCE] Starting reference validation for {table_name} "
            f"against {ref_table_name} | Mode={report_type}, Filter={filter_rows}",
            ignore=False
        )

        # Load and prepare reference table
        ref_df = self.spark.table(ref_table_name).select(*table_cols).distinct()

        # Rename reference table columns to match df columns (for mapping)
        rename_map = {src: tgt for src, tgt in zip(table_cols, df_cols) if src != tgt}
        for src_col, tgt_col in rename_map.items():
            ref_df = ref_df.withColumnRenamed(src_col, tgt_col)

        # Prefix columns to avoid ambiguity
        df_prefixed = df.select([F.col(c).alias(f"df_{c}") for c in df.columns])
        ref_prefixed = ref_df.select([F.col(c).alias(f"ref_{c}") for c in ref_df.columns])

        # Case-insensitive join condition
        join_cond = [
            F.lower(F.col(f"df_{c}")) == F.lower(F.col(f"ref_{c}")) for c in df_cols
        ]

        # Identify mismatched rows using left_anti join
        mismatch_df = df_prefixed.join(ref_prefixed, on=join_cond, how="left_anti")
        mismatch_count = mismatch_df.count()

        if mismatch_count > 0:
            total_count = df.count()
            self.globallog.info(
                f"[CHECK_REFERENCE] Found {mismatch_count}/{total_count} rows in {table_name} "
                f"without matching reference in {ref_table_name}",
                ignore=False
            )

            unsafe_types = ("decimal", "timestamp", "date")
            sanitize_cols = [
                f.name for f in mismatch_df.schema.fields
                if f.dataType.typeName() in unsafe_types
            ]

            mismatch_df = mismatch_df.select([
                F.col(c).cast("string").alias(c) if c in sanitize_cols else F.col(c)
                for c in mismatch_df.columns
            ])

            decimal_cols = [f.name for f in mismatch_df.schema.fields if f.dataType.typeName() == "decimal"]
            mismatch_df = mismatch_df.select([
                F.col(c).cast("string").alias(c) if c in decimal_cols else F.col(c)
                for c in mismatch_df.columns
            ])

            # Get sample mismatched record
            sample_payload = {}
            sample_row = mismatch_df.limit(1).toPandas().to_dict(orient="records")
            if sample_row:
                sample_payload = {k.replace("df_", ""): v for k, v in sample_row[0].items()}

            # Prepare common error message
            message = (
                f"Reference mismatch (filter={'yes' if filter_rows else 'no'}): {mismatch_count}/{total_count} rows in {table_name}"
                f"have no matching records in {ref_table_name} for mapping {list(zip(df_cols, table_cols))}."
            )

            # ====== MODE 1: ERROR - FAIL ======
            if report_type.lower() == "error":
                self._handle_failure(
                    df=df,
                    event_code="ERR_REFERENCE",
                    error_message=message,
                    task_execution_id=task_execution_id,
                    workflow_execution_id=workflow_execution_id,
                    table_name=table_name,
                    column_names=df_cols,
                    record_payload=sample_payload
                )

            # ====== MODE 2: WARNING ======
            else:
                self.logger.log_data_event(
                    event_code="WARN_REFERENCE_MISMATCH",
                    task_execution_id=task_execution_id or "N/A",
                    table_name=table_name,
                    column_name=",".join(df_cols),
                    record_payload=sample_payload,
                    event_time=datetime.now(timezone.utc),
                    error_message=message
                )

                if filter_rows:
                    # Return only valid rows (case-insensitive inner join)
                    filtered_df = (
                        df_prefixed.join(ref_prefixed, on=join_cond, how="inner")
                        .select([F.col(f"df_{c}").alias(c) for c in df.columns])
                    )

                    filtered_count = filtered_df.count()
                    self.globallog.info(
                        f"[CHECK_REFERENCE][WARNING] Filtered out {mismatch_count} invalid rows. "
                        f"Valid rows retained: {filtered_count}",
                        ignore=False
                    )
                    return filtered_df

                else:
                    # Just warn and continue without filtering
                    self.globallog.info(
                        f"[CHECK_REFERENCE][WARNING] Proceeding without filtering. "
                        f"{mismatch_count} rows may contain invalid references.",
                        ignore=False
                    )

        else:
            self.globallog.info(
                f"[CHECK_REFERENCE] All {df.count()} rows in {table_name} are valid against {ref_table_name}",
                ignore=False
            )

        return df


