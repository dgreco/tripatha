package org.tripatha.sparql;

/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 * 
 *   http://www.apache.org/licenses/LICENSE-2.0
 * 
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

import java.util.Arrays;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.ConfigurationPropertiesScan;

/** Starts the Tripatha SPARQL endpoint, or dispatches offline CLI subcommands ({@code bulk-load}, {@code backup}, {@code compact}, {@code dump}). */
@SpringBootApplication
@ConfigurationPropertiesScan
public class RyaSparqlApplication {
    public static void main(final String[] args) {
        if (args.length > 0) {
            switch (args[0]) {
                case "bulk-load" -> System.exit(BulkLoadCli.run(
                        Arrays.copyOfRange(args, 1, args.length), System.out, System.err));
                case "backup" -> System.exit(StoreAdminCli.runBackup(
                        Arrays.copyOfRange(args, 1, args.length), System.out, System.err));
                case "compact" -> System.exit(StoreAdminCli.runCompact(
                        Arrays.copyOfRange(args, 1, args.length), System.out, System.err));
                case "dump" -> System.exit(StoreAdminCli.runDump(
                        Arrays.copyOfRange(args, 1, args.length), System.out, System.err));
                default -> { }
            }
        }
        SpringApplication.run(RyaSparqlApplication.class, args);
    }
}
