from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from datetime import datetime, timezone
import sys
from functools import reduce
from operator import or_

sys.path.append("/Workspace/Repos/kinaxis_consultor1@be-liv-externos.com/DBCleanProcessBelivDataDev/CleanProcessKinaxis/sharedutils")
from Execution_Logger import ExecutionLogger
# from notification import WorkflowHandler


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

        # ---  Send Notification (both for warning and error) ---
        # try:
        #     workflow_handler = WorkflowHandler(
        #         self.logger,
        #         self.globallog,
        #         self.batch_execution_id
        #     )

        #     self.globallog.info("[HANDLE_FAILURE] Sending notification...", ignore=False)
        #     workflow_handler.send_notification(
        #         job_name=f"wf_{table_name}",
        #         error_type="failure" if error_type == "error" else error_type,
        #         event_code=event_code,
        #         table_name=table_name,
        #         error_message=error_message,
        #         record_payload=record_payload
        #     )
        #     self.globallog.info("[HANDLE_FAILURE] Notification sent successfully", ignore=False)
        # except Exception as e:
        #     self.globallog.info(f"[HANDLE_FAILURE] Failed to send notification: {str(e)}", ignore=False)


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

        # get configurable sample record limit
        sample_record_limit = int(100)

        dup_groups = (
            df.groupBy([F.col(c) for c in key_columns])
            .count()
            .filter(F.col("count") > 1)
        )

        dup_count = dup_groups.count()
        self.globallog.info(f"[CHECK_DUPLICATES] Duplicate count = {dup_count}", ignore=False)

        if dup_count > 0:

            # get all duplicate key combinations (limited by config)
            duplicate_keys_df = dup_groups.select(*key_columns).distinct().limit(sample_record_limit)

            # --- SANITIZE unsafe data types for JSON serialization ---
            unsafe_types = ("decimal", "timestamp", "date")
            sanitize_cols = [
                f.name for f in duplicate_keys_df.schema.fields
                if f.dataType.typeName() in unsafe_types
            ]
            duplicate_keys_df = duplicate_keys_df.select([
                F.col(c).cast("string").alias(c) if c in sanitize_cols else F.col(c)
                for c in duplicate_keys_df.columns
            ])

            # convert to payload
            sample_list = duplicate_keys_df.toPandas().to_dict(orient="records")
            sample_payload = sample_list if sample_list else {}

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



    # def check_duplicates(
    #     self,
    #     df: DataFrame,
    #     key_columns: list,
    #     task_execution_id: str,
    #     workflow_execution_id: str,
    #     table_name: str
    # ) -> DataFrame:
    #     """
    #     Checks for duplicate rows based on key_columns.
    #     If duplicates found, logs error & fails workflow with:
    #     - event_code
    #     - columns used
    #     - sample record payload
    #     Returns df if valid.
    #     """
    #     self.globallog.info(f"[CHECK_DUPLICATES] Running duplicate check on {table_name} using keys {key_columns}", ignore=False)

    #     dup_groups = (
    #         df.groupBy([F.col(c) for c in key_columns])
    #         .count()
    #         .filter(F.col("count") > 1)
    #     )

    #     dup_count = dup_groups.count()
    #     self.globallog.info(f"[CHECK_DUPLICATES] Duplicate count = {dup_count}", ignore=False)

    #     if dup_count > 0:
    #         # get a sample duplicate group key
    #         sample_keys = dup_groups.limit(1).collect()
    #         sample_key_values = {}
    #         if sample_keys:
    #             row = sample_keys[0]
    #             for c in key_columns:
    #                 sample_key_values[c] = row[c] if c in row else None

    #         # get a sample full record matching those keys
    #         if sample_key_values:
    #             # build a combined condition expression
    #             cond_expr = None
    #             for c in key_columns:
    #                 expr = (F.col(c) == sample_key_values[c])
    #                 cond_expr = expr if cond_expr is None else (cond_expr & expr)

    #             if cond_expr is not None:
    #                 mismatch_df = df.filter(cond_expr).limit(1)

    #                 # --- SANITIZE unsafe data types for JSON serialization ---
    #                 unsafe_types = ("decimal", "timestamp", "date")
    #                 sanitize_cols = [
    #                     f.name for f in mismatch_df.schema.fields
    #                     if f.dataType.typeName() in unsafe_types
    #                 ]
    #                 mismatch_df = mismatch_df.select([
    #                     F.col(c).cast("string").alias(c) if c in sanitize_cols else F.col(c)
    #                     for c in mismatch_df.columns
    #                 ])

    #                 sample_list = mismatch_df.toPandas().to_dict(orient="records")
    #                 if sample_list:
    #                     sample_payload = sample_list[0]

    #         error_message = f"Duplicate check failed: {dup_count} duplicate groups found on keys {key_columns} in {table_name}"
    #         event_code = "ERR_DUPLICATES"

    #         self._handle_failure(
    #             df=df,
    #             event_code=event_code,
    #             error_message=error_message,
    #             task_execution_id=task_execution_id,
    #             workflow_execution_id=workflow_execution_id,
    #             table_name=table_name,
    #             column_names=key_columns,
    #             record_payload=sample_payload
    #         )

    #     self.globallog.info(f"[CHECK_DUPLICATES] Passed. No duplicates found on {key_columns} for {table_name}", ignore=False)
    #     return df



        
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
            # --- Sanitize unsafe types for logging ---
            unsafe_types = ("decimal", "timestamp", "date")
            sanitize_cols = [
                f.name for f in violations.schema.fields
                if f.dataType.typeName() in unsafe_types
            ]

            violations_sanitized = violations.select([
                F.col(c).cast("string").alias(c) if c in sanitize_cols else F.col(c)
                for c in violations.columns
            ])
            # -----------------------------------------

            sample_payload = violations_sanitized.limit(1).toPandas().to_dict(orient="records")[0]
            error_message = f"Business rule violation: {rule_name}. {count} rows failed in {table_name}"
            self._handle_failure(
                df=df,
                event_code=event_code,
                error_message=error_message,
                task_execution_id=task_execution_id,
                workflow_execution_id=workflow_execution_id,
                table_name=table_name,
                column_names=df_cols,
                record_payload=sample_payload,
                error_type="warning"
            )
        else:
            self.globallog.info(f"[BUSINESS_RULE] Passed: {rule_name} on {table_name}", ignore=False)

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

            # -------------------- 🔹 Step 1: Read overrides if present --------------------
            try:

                override_query = f"""
                    SELECT severity_level, filter_condition
                    FROM beliv_prd.synexis.validation_rule_overrides
                    WHERE LOWER(table_name) = LOWER('{table_name}')
                    AND LOWER(reference_table_name) = LOWER('{ref_table_name}')
                    AND is_active = true
                    LIMIT 1
                """
                override_df = self.spark.sql(override_query)
                override = override_df.collect()

                if override:
                    override_row = override[0]
                    if override_row["severity_level"]:
                        report_type = override_row["severity_level"].strip().lower()
                        self.globallog.info(
                            f"[CHECK_REFERENCE] Override applied for {table_name}: severity_level={report_type}",
                            ignore=False
                        )

                    if override_row["filter_condition"] is not None:
                        # safely parse to bool; Spark might return string
                        val = str(override_row["filter_condition"]).strip().lower()
                        filter_rows = val in ["1", "true", "yes", "y"]
                        self.globallog.info(
                            f"[CHECK_REFERENCE] Override applied for {table_name}: filter_condition={filter_rows}",
                            ignore=False
                        )
                else:
                    self.globallog.info(
                        f"[CHECK_REFERENCE] No active overrides found for {table_name}, proceeding with defaults.",
                        ignore=False
                    )

            except Exception as e:
                self.globallog.error(
                    f"[CHECK_REFERENCE] Failed to fetch overrides for {table_name}: {str(e)}",
                    ignore=False
                )

            # Log start
            self.globallog.info(
                f"[CHECK_REFERENCE] Starting reference validation for {table_name} "
                f"against {ref_table_name} | Mode={report_type}, Filter={filter_rows}",
                ignore=False
            )

            # Load and prepare reference table
            ref_df = self.spark.table(ref_table_name).select(*table_cols).distinct()    
            sample_record_limit = int(100)

            # Rename reference table columns to match df columns (for mapping)
            rename_map = {src: tgt for src, tgt in zip(table_cols, df_cols) if src != tgt}
            for src_col, tgt_col in rename_map.items():
                ref_df = ref_df.withColumnRenamed(src_col, tgt_col)

            # Prefix columns to avoid ambiguity
            df_prefixed = df.select([F.col(c).alias(f"df_{c}") for c in df.columns])
            ref_prefixed = ref_df.select([F.col(c).alias(f"ref_{c}") for c in ref_df.columns])

            # # Case-insensitive join condition
            # join_cond = [
            #     F.lower(F.col(f"df_{c}")) == F.lower(F.col(f"ref_{c}")) for c in df_cols
            # ]

            # # Identify mismatched rows using left_anti join
            # mismatch_df = df_prefixed.join(ref_prefixed, on=join_cond, how="left_anti")
            # mismatch_count = mismatch_df.count()

            # Case-insensitive join condition
            join_cond = [
                F.lower(F.col(f"df_{c}")) == F.lower(F.col(f"ref_{c}")) for c in df_cols
            ]

            # ---- FIX: explicitly mark rows with NULL join keys as mismatches ----
            # build expression: any df_{c} IS NULL
            null_check_exprs = [F.col(f"df_{c}").isNull() for c in df_cols]
            
            # combine into single OR expression (if only one column, reduce still works)
            any_null_expr = reduce(or_, null_check_exprs) if len(null_check_exprs) > 1 else null_check_exprs[0]

            # rows with nulls in any key (these should be considered invalid references)
            null_key_rows = df_prefixed.filter(any_null_expr)

            # Identify mismatched rows using left_anti join (case-insensitive)
            left_anti_mismatch = df_prefixed.join(ref_prefixed, on=join_cond, how="left_anti")

            # Union left_anti mismatches with null-key rows and remove duplicates (if any)
            mismatch_df = left_anti_mismatch.unionByName(null_key_rows).dropDuplicates()

            # Now count mismatches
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
                # sample_payload = {}
                # sample_row = mismatch_df.limit(1).toPandas().to_dict(orient="records")
                # if sample_row:
                #     sample_payload = {k.replace("df_", ""): v for k, v in sample_row[0].items()}

                # === Modified part: collect all distinct key columns of invalid references ===
                key_cols_prefixed = [f"df_{c}" for c in df_cols]
                distinct_keys = mismatch_df.select(*key_cols_prefixed).distinct().limit(50)
                sample_payload = [
                {c.replace("df_", ""): row[c] for c in key_cols_prefixed}
                for row in distinct_keys.collect()
                ]

                # ===========================================================================
                # Prepare common error message
                # ===========================================================================
                message = (
                    f"Reference mismatch (filter={'yes' if filter_rows else 'no'}): {mismatch_count}/{total_count} rows in {table_name} "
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


#     from pyspark.sql import DataFrame
# import pandas as pd
# import io

# class ValidationUtils:
#     def __init__(self, spark, globallog, azure_conn, settings):
#         self.spark = spark
#         self.globallog = globallog
#         self.azure_conn = azure_conn
#         self.settings = settings

#     def _handle_failure(
#         self,
#         df,
#         event_code,
#         error_message,
#         task_execution_id,
#         workflow_execution_id,
#         table_name,
#         column_names,
#         record_payload
#     ):
#         """Handles validation failure consistently."""
#         self.globallog.error(f"[{event_code}] {error_message}", ignore=False)
#         raise Exception(error_message)

#     def check_file_integrity(
#         self,
#         source_path: str,
#         file_name: str,
#         schema,
#         sheet_name: str,
#         skiprows: int = 0,
#         task_execution_id: str = None,
#         workflow_execution_id: str = None,
#         table_name: str = None
#     ) -> pd.DataFrame:
#         """
#         Validation for file integrity before Silver Reader processing.

#         Checks performed:
#         - File exists in Azure blob storage
#         - Sheet name exists in Excel file
#         - File schema matches expected Spark schema

#         Returns:
#         - A pandas DataFrame if all validations pass.
#         """
#         self.globallog.info(f"[CHECK_FILE_INTEGRITY] Starting validation for file '{file_name}'", ignore=False)

#         try:
#             # Verify file existence in blob storage
#             files = self.azure_conn.lista_blobs(
#                 self.settings.CRUDOS_CONTAINER_NAME, 
#                 basePath=source_path, 
#                 extension=".xlsx"
#             )
#             expected_file_path = source_path + file_name

#             if expected_file_path not in files:
#                 error_message = f"File '{file_name}' not found in '{source_path}'. Files found: {files}"
#                 event_code = "ERR_FILE_NOT_FOUND"
#                 self._handle_failure(
#                     df=None,
#                     event_code=event_code,
#                     error_message=error_message,
#                     task_execution_id=task_execution_id,
#                     workflow_execution_id=workflow_execution_id,
#                     table_name=table_name,
#                     column_names=[],
#                     record_payload={}
#                 )

#             # Download Excel file bytes
#             excel_bytes = self.azure_conn.download_file_to_bytes(
#                 container=self.settings.CRUDOS_CONTAINER_NAME,
#                 path=expected_file_path
#             )
#             excel_file = pd.ExcelFile(io.BytesIO(excel_bytes))
#             available_sheets = excel_file.sheet_names

#             # Validate sheet name
#             if sheet_name not in available_sheets:
#                 error_message = (
#                     f"Sheet '{sheet_name}' not found in file '{file_name}'. "
#                     f"Available sheets: {available_sheets}"
#                 )
#                 event_code = "ERR_SHEET_NOT_FOUND"
#                 self._handle_failure(
#                     df=None,
#                     event_code=event_code,
#                     error_message=error_message,
#                     task_execution_id=task_execution_id,
#                     workflow_execution_id=workflow_execution_id,
#                     table_name=table_name,
#                     column_names=[],
#                     record_payload={}
#                 )

#             # Load sheet into pandas DataFrame
#             df = pd.read_excel(io.BytesIO(excel_bytes), sheet_name=sheet_name, skiprows=2)
#             df.columns = [col.strip() for col in df.columns]

#             # Schema validation
#             expected_cols = [field.name for field in schema.fields]
#             actual_cols = list(df.columns)
#             missing_cols = [c for c in expected_cols if c not in actual_cols]
#             extra_cols = [c for c in actual_cols if c not in expected_cols]

#             if missing_cols or extra_cols:
#                 error_message = (
#                     f"Schema mismatch in '{file_name}'. "
#                     f"Missing columns: {missing_cols or 'None'}. "
#                     f"Unexpected columns: {extra_cols or 'None'}."
#                 )
#                 event_code = "ERR_SCHEMA_MISMATCH"
#                 self._handle_failure(
#                     df=None,
#                     event_code=event_code,
#                     error_message=error_message,
#                     task_execution_id=task_execution_id,
#                     workflow_execution_id=workflow_execution_id,
#                     table_name=table_name,
#                     column_names=actual_cols,
#                     record_payload={}
#                 )

#             self.globallog.info(f"[CHECK_FILE_INTEGRITY] Validation passed for file '{file_name}'", ignore=False)
#             return df

#         except Exception as e:
#             self.globallog.error(
#                 f"[CHECK_FILE_INTEGRITY] Unexpected error validating '{file_name}': {str(e)}",
#                 ignore=False
#             )
#             raise e



