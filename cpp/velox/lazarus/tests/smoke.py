# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements.  See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License.  You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
from pyspark.sql import SparkSession
spark = SparkSession.builder.appName("Lazarus Gluten hash smoke").getOrCreate()
try:
    raw = spark.range(0, 60000, 1, 8).selectExpr(
        "id % 17 as k", "if(id % 5 = 0, null, id) as amount")
    result = raw.groupBy("k").sum("amount")
    result.explain(True)
    sums = {int(r[0]): int(r[1]) for r in result.collect()}
    expected = {i: sum(j for j in range(i, 60000, 17) if j % 5) for i in range(17)}
    assert sums == expected, sums
    print("PASS Spark grouped sums. Check executor logs for Lazarus transfer evidence.")
finally:
    spark.stop()
