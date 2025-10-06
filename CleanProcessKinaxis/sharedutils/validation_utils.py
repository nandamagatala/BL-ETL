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
            event_code = "ERR_2001"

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
    
    
    def check_reference(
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

        # Read the reference table
        ref_df = self.spark.table(ref_table_name).select(*table_cols).distinct()

        # Rename columns of ref_df to match df columns temporarily for join
        # e.g., if df_cols = ["colA", "colB"] and table_cols = ["tA", "tB"]
        rename_map = {}
        for src, tgt in zip(table_cols, df_cols):
            if src != tgt:
                rename_map[src] = tgt

        for src_col, tgt_col in rename_map.items():
            ref_df = ref_df.withColumnRenamed(src_col, tgt_col)

        # perform left-anti join: df rows that do NOT match in ref_df
        mismatch_df = df.join(ref_df, on=df_cols, how="left_anti")

        mismatch_count = mismatch_df.count()
        self.globallog.info(f"[CHECK_REFERENCE] Mismatch count = {mismatch_count}", ignore=False)

        if mismatch_count > 0:
            # sample a record from mismatch
            sample_payload = {}
            sample_row = mismatch_df.limit(1).toPandas().to_dict(orient="records")
            if sample_row:
                sample_payload = sample_row[0]

            event_code = "ERR_REFERENCE"
            error_message = (
                f"Reference check failed: {mismatch_count} rows in {table_name} have no matching values in reference table {ref_table_name} "
                f"for columns mapping {list(zip(df_cols, table_cols))}"
            )

            # Call failure handler with context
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

        # success case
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
