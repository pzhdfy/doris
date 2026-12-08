// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

suite("test_paimon_count", "p0,external") {

    logger.info("start paimon test")
    String enabled = context.config.otherConfigs.get("enablePaimonTest")
    if (enabled == null || !enabled.equalsIgnoreCase("true")) {
        logger.info("disabled paimon test")
        return
    }

    try {
        String catalog_name = "test_paimon_count"
        String hdfs_port = context.config.otherConfigs.get("hive2HdfsPort")
        String externalEnvIp = context.config.otherConfigs.get("externalEnvIp")
        sql """drop catalog if exists ${catalog_name}"""
        sql """create catalog if not exists ${catalog_name} properties (
            "type" = "paimon",
            "paimon.catalog.type"="filesystem",
            "warehouse" = "hdfs://${externalEnvIp}:${hdfs_port}/user/doris/paimon1"
        );"""
        sql """use `${catalog_name}`.`db1`"""

        def test_cases = { String force ->
            sql """ set force_jni_scanner=${force} """
            qt_append_select """ select * from append_table order by product_id; """
            qt_append_count """ select count(*) from append_table; """
            qt_merge_on_read_select """ select * from merge_on_read_table order by product_id; """
            qt_merge_on_read_count """ select count(*) from merge_on_read_table; """
            qt_deletion_vector_select """ select * from deletion_vector_parquet order by id; """
            qt_deletion_vector_count """ select count(*) from deletion_vector_parquet; """
        }

        // All "RowsRead" counter values of one query profile (counters are reported as
        // "CounterName: value", possibly with a parenthesized raw form).
        def profileCounterValues = { String profileText, String counterName ->
            def values = []
            def matcher = profileText =~ ("(?m)^\\s*(?:-\\s*)?" +
                    java.util.regex.Pattern.quote(counterName) + ":\\s+([^\\n]+)")
            while (matcher.find()) {
                String valueText = matcher.group(1).toString()
                def exact = valueText =~ /\(([0-9,]+)\)/
                String rawValue
                if (exact.find()) {
                    rawValue = exact.group(1)
                } else {
                    def number = valueText =~ /([0-9,]+)/
                    rawValue = number.find() ? number.group(1) : null
                }
                if (rawValue != null) {
                    values.add(Long.parseLong(rawValue.replace(",", "")))
                }
            }
            return values
        }

        // A table-level count(*) pushdown answers from the table metadata: the reader
        // fabricates the input rows for the upper aggregate in memory, so no rows are
        // read from storage and the profile's RowsRead must stay 0 (RowsRead feeds the
        // query's ScanRows in the audit log; a metadata-only count must not look like a
        // full scan of the table).
        def test_count_pushdown_rows_read_is_zero = { String force ->
            sql """ set force_jni_scanner=${force} """
            String tag = "paimon_count_rows_read_" + UUID.randomUUID().toString()
            profile(tag) {
                run {
                    sql """ /* ${tag} */ select count(*) from append_table; """
                    // Scanner-close profile counters are populated asynchronously after
                    // the query returns; give the close path a moment before reading it.
                    Thread.sleep(5000)
                }
                check { profileString, exception ->
                    if (exception != null) {
                        throw exception
                    }
                    def rowsRead = profileCounterValues(profileString, "RowsRead")
                    logger.info("count pushdown (force_jni_scanner=${force}) RowsRead: ${rowsRead}")
                    assertTrue(rowsRead.isEmpty() || rowsRead.sum() == 0L,
                            "count(*) pushdown must not report fabricated metadata rows as " +
                                    "RowsRead/ScanRows, got ${rowsRead} from profile:\n${profileString}")
                }
            }
        }

        def test_table_count_push_down = { String force ->
            sql """ set force_jni_scanner=${force} """
            explain {
                sql("select count(*) from append_table;")
                contains "pushdown agg=COUNT (12)"
            }
            explain {
                sql("select count(*) from merge_on_read_table;")
                contains "pushdown agg=COUNT (8)"
            }
            explain {
                sql("select count(*) from deletion_vector_parquet;")
                contains "pushdown agg=COUNT (-1)"
            }
        }

        test_cases("false")
        test_cases("true")
        test_table_count_push_down("false")
        test_table_count_push_down("true")
        test_count_pushdown_rows_read_is_zero("false")
        test_count_pushdown_rows_read_is_zero("true")
    } finally {
        sql """set force_jni_scanner=false"""
    }
}