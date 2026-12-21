#!/usr/bin/env python3
# Copyright 2026 David Greco
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
"""
Bidirectional PySpark Knowledge-Graph Analytics with Tripatha DataSource V2 (O12).

Reads RDF quads directly from Accumulo, HBase, or RocksDB via format("tripatha")
with predicate pushdown and cell-level visibility enforcement, computes per-entity
out-degree statistics in Spark SQL, and writes the derived analytics quads back
into a dedicated named graph with a visibility label.

Run with:
  spark-submit \
    --jars tripatha.spark/target/tripatha.spark-<version>-job.jar \
    examples/python/pyspark_graph_analytics.py \
    --backend hbase --table-prefix tripatha_ --auths PUBLIC,ANALYTICS \
    --hbase-zk zk1:2181,zk2:2181
"""

import argparse
from pyspark.sql import SparkSession, functions as F

XSD_INTEGER = "http://www.w3.org/2001/XMLSchema#integer"


def main() -> None:
    parser = argparse.ArgumentParser(description="Tripatha PySpark bidirectional graph analytics")
    parser.add_argument("--backend", required=True, choices=["hbase", "accumulo", "rocksdb"])
    parser.add_argument("--table-prefix", default="tripatha_")
    parser.add_argument("--auths", default="PUBLIC")
    parser.add_argument("--write-visibility", default="PUBLIC")
    parser.add_argument("--target-graph", default="urn:graph:spark-analytics")
    parser.add_argument("--rocksdb-path", default=None)
    parser.add_argument("--hbase-zk", default=None)
    parser.add_argument("--accumulo-instance", default=None)
    parser.add_argument("--accumulo-zk", default=None)
    parser.add_argument("--accumulo-user", default="root")
    parser.add_argument("--accumulo-password", default=None)
    args = parser.parse_args()

    opts = {
        "backend": args.backend,
        "tablePrefix": args.table_prefix,
        "auths": args.auths,
    }
    if args.backend == "rocksdb":
        if not args.rocksdb_path:
            raise SystemExit("--rocksdb-path is required for backend=rocksdb")
        opts["rocksdb.path"] = args.rocksdb_path
    elif args.backend == "hbase":
        if args.hbase_zk:
            opts["hbase.conf.hbase.zookeeper.quorum"] = args.hbase_zk
    elif args.backend == "accumulo":
        if args.accumulo_instance:
            opts["accumulo.instance.name"] = args.accumulo_instance
        if args.accumulo_zk:
            opts["accumulo.instance.zookeepers"] = args.accumulo_zk
        opts["accumulo.auth.principal"] = args.accumulo_user
        if args.accumulo_password:
            opts["accumulo.auth.token"] = args.accumulo_password

    spark = SparkSession.builder.appName("tripatha-graph-analytics").getOrCreate()
    try:
        # 1. Read RDF quads with split-aligned parallel partitions and cell visibility
        quads = spark.read.format("tripatha").options(**opts).load()
        total = quads.count()
        print(f"Read {total:,} visible quads from {args.backend} ({args.table_prefix})")

        # 2. Compute top-100 entities by out-degree in Spark SQL
        degrees = (
            quads.groupBy("subject")
            .agg(F.count("*").alias("out_degree"))
            .orderBy(F.desc("out_degree"))
            .limit(100)
        )
        degrees.show(10, truncate=False)

        # 3. Materialize derived triples back into Tripatha with visibility + named graph
        derived_quads = degrees.select(
            F.col("subject"),
            F.lit("urn:tripatha:analytics#outDegree").alias("predicate"),
            F.col("out_degree").cast("string").alias("object"),
            F.lit(XSD_INTEGER).alias("datatype"),
        )
        (
            derived_quads.write.format("tripatha")
            .mode("append")
            .options(**opts)
            .option("defaultGraph", args.target_graph)
            .option("defaultVisibility", args.write_visibility)
            .save()
        )
        print(
            f"Wrote {derived_quads.count()} derived degree quads to "
            f"graph={args.target_graph} (visibility={args.write_visibility})"
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
