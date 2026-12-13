<!--
Copyright 2026 David Greco

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
-->

# Accumulo tablet-server iterators

Tripatha ships two scan-time iterators in one small JAR. `EntityIntersectingIterator` intersects or counts the terms in an entity shard. `RangeCountingIterator` counts the matches in each lookup range. The server supplies Accumulo and Hadoop. Neither iterator needs RDF4J or the rest of Tripatha on the server.

## Build and check

Run from the Tripatha repository root with JDK 25. This module compiles with `--release 17` for Java 17 tablet servers. The application still targets Java 25.

```bash
mvn -pl tripatha.accumulo.iterators clean verify
jar=tripatha.accumulo.iterators/target/tripatha.accumulo.iterators-1.0.0-SNAPSHOT.jar
shasum -a 256 "$jar"
for type in EntityIntersectingIterator RangeCountingIterator; do
  javap -verbose -classpath "$jar" "org.tripatha.accumulo.iterators.$type" | grep 'major version'
done
```

Both classes should report major version 61. Use the same verified file on every server. A later build of the same snapshot may have a different checksum.

## Kubernetes installation

First check the actual tablet-server JVM and classpath. The Accumulo 2.1.6 image used for the [500M trial](../PERFORMANCE-REVIEW.md#phase-844-server-side-intersection) includes `/opt/accumulo/lib/*` directly. Its classpath does not include `lib/ext`. Put the JAR in the server image or mount it as a single file. Mounting a volume over the whole library directory hides Accumulo's own libraries.

For the single-file approach, use an immutable ConfigMap with a name derived from the JAR checksum. The following command generates a manifest for review. Set the namespace to the one hosting the tablet servers.

```bash
namespace=accumulo
digest=$(shasum -a 256 "$jar" | cut -d' ' -f1)
name=tripatha-iterators-${digest:0:12}
kubectl -n "$namespace" create configmap "$name" \
  --from-file=tripatha-iterators.jar="$jar" --dry-run=client -o yaml > "$name.yaml"
printf '\nimmutable: true\n' >> "$name.yaml"
```

Keep the ConfigMap and the following fields in the deployment source so they survive a rebuild of the cluster. Replace `CONFIG_MAP_NAME` with the generated name. Merge these entries into the existing volumes and the tablet-server container's mounts.

```yaml
spec:
  template:
    spec:
      volumes:
        - name: tripatha-iterators
          configMap:
            name: CONFIG_MAP_NAME
            defaultMode: 292 # 0444
      containers:
        - name: tserver
          volumeMounts:
            - name: tripatha-iterators
              mountPath: /opt/accumulo/lib/tripatha-iterators.jar
              subPath: tripatha-iterators.jar
              readOnly: true
```

1. Check that the tablet servers are ready, all tablets are online and there is room to move one server's tablets. Record the current StatefulSet revision, update strategy and previous JAR configuration. Test the JAR in the same image before touching the StatefulSet.
2. Stage the ConfigMap. For a zero-based StatefulSet with eight replicas and a rolling update strategy, apply the mount **and** `spec.updateStrategy.rollingUpdate.partition: 7` in the same update. Only ordinal 7 should restart. Use the existing graceful stop hook. Keep clients on client-side execution during a mixed rollout.
3. Check the new pod's readiness and mounted SHA-256, server registration, tablet availability and disruption budget. Wait for recovery before lowering the partition by one. Repeat down to zero. A new ConfigMap name is required when the JAR changes, since the mounted file uses `subPath`.
4. Check the final revision and checksum across all replicas. Reopen long-lived stores. Accumulo capability results are cached per table for the lifetime of a store, including a failed check.

To roll back, first move affected readers to client execution. In Tripatha's query settings, set both `query.entityindex.servers=false` and `query.join.countunused=false` and drain active queries. Restore only the previous mount and volume configuration, using the same staged rollout. If this was the first install, remove the two entries. Reopen stores and restore the previous query settings. Check the client plans and answers again before deleting an unused ConfigMap. No index rebuild, table setting change or data reload is needed.

## Validate on an existing store

Run the [server and client comparison](../tripatha.loader/README.md#verifying-server-side-intersection) with the prepared store's actual connection, prefix, size and index settings. The external benchmark checks the dataset before it runs.

Check `plans.txt` for `entity intersection ignores ratio` and the selected lists. The configured `server_intersection` flag alone does not establish that the servers loaded the class. In a fresh client, `Store.canIntersect` on the entity table and `Store.countsWithoutReading` on the statement table check availability. Confirm the result signatures and compare actual scan entries with the client controls. For a count query also compare the aggregate value, since both paths can return one row with different values.

For details on query planning and costs, see [the entity index](../ARCH.md#137-the-entity-index-stars-shard-by-shard) and the [benchmark guide](../tripatha.loader/README.md#automated-join-regression-checks).
