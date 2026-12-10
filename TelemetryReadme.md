Create the telemetry table with

```sql
CREATE TABLE cisco_baseline (
    name SYMBOL,
    timestamp TIMESTAMP,
    'EncodingPath' SYMBOL,
    'Producer' SYMBOL,
    'acl_in_rpf_packets' LONG,
    'active_routes_count' LONG,
    'af_name' SYMBOL,
    'as' INT,
    'backup_routes_count' LONG,
    bandwidth LONG,
    'bytes_received' LONG,
    'bytes_sent' LONG,
    'carrier_transitions' LONG,
    'checksum_error_packets' LONG,
    'crc_errors' LONG,
    'deleted_routes_count' LONG,
    'df_unreachable_packets' LONG,
    'discard_packets' LONG,
    'encapsulation_failure_packets' LONG,
    'fragmenation_consumed_packets' LONG,
    'fragmenation_failure_packets' LONG,
    'free_application_memory' LONG,
    'free_physical_memory' LONG,
    'global__established_neighbors_count_total' LONG,
    'global__neighbors_count_total' LONG,
    'global__nexthop_count' LONG,
    'global__restart_count' LONG,
    'gre_error_drop' LONG,
    'gre_lookup_failed_drop' LONG,
    'incomplete_adjacency_packets' LONG,
    'input_data_rate' LONG,
    'input_drops' LONG,
    'input_errors' LONG,
    'input_ignored_packets' LONG,
    'input_load' LONG,
    'input_packet_rate' LONG,
    'input_queue_drops' LONG,
    'instance_name' SYMBOL,
    'interface_name' SYMBOL,
    'lisp_decap_error_drops' LONG,
    'lisp_encap_error_drops' LONG,
    'lisp_punt_drops' LONG,
    'load_interval' LONG,
    'mpls_disabled_interface' LONG,
    'multi_label_drops' LONG,
    'no_route_packets' LONG,
    'node_name' SYMBOL,
    'null_packets' LONG,
    'output_buffer_failures' LONG,
    'output_data_rate' LONG,
    'output_drops' LONG,
    'output_errors' LONG,
    'output_load' LONG,
    'output_packet_rate' LONG,
    'output_queue_drops' LONG,
    'packets_received' LONG,
    'packets_sent' LONG,
    'paths_count' LONG,
    'peak_input_data_rate' LONG,
    'peak_input_packet_rate' LONG,
    'peak_output_data_rate' LONG,
    'peak_output_packet_rate' LONG,
    'performance_statistics__global__configuration_items_processed' LONG,
    'performance_statistics__global__ipv4rib_server__is_rib_connection_up' BOOLEAN,
    'performance_statistics__global__ipv4rib_server__rib_connection_up_count' LONG,
    'performance_statistics__vrf__inbound_update_messages' LONG,
    'protocol_route_memory' LONG,
    'punt_unreachable_packets' LONG,
    'ram_memory' LONG,
    reliability LONG,
    'route_table_name' SYMBOL,
    'routes_counts' LONG,
    'rp_destination_drop_packets' LONG,
    'rpf_check_failure_packets' LONG,
    'saf_name' SYMBOL,
    'system_ram_memory' LONG,
    'total_cpu_fifteen_minute' LONG,
    'total_cpu_five_minute' LONG,
    'total_cpu_one_minute' LONG,
    'total_number_of_drop_packets' LONG,
    'unresolved_prefix_packets' LONG,
    'unsupported_feature_packets' LONG,
    'vrf_name' SYMBOL,
    'vrf__neighbors_count' LONG,
    'vrf__network_count' LONG,
    'vrf__path_count' LONG,
    'vrf__update_messages_received' LONG
) TIMESTAMP(timestamp) PARTITION BY DAY WAL;
```

Compile

```bash
mvn -DskipTests package
```

The QuestDB client version is a Maven property (`questdb.client.version`, default `1.3.12`
from Maven Central). See the main [README](./README.md#compile) for details.

Send data with

```bash
mvn exec:java \
  -Dexec.mainClass=com.example.sender.TelemetryParallelSender \
  -Dexec.args="--protocol qwp \
               --addrs localhost:9000 \
               --csv ./cisco_baseline_500gbps.csv.gz \
               --total-events 1000 \
               --num-senders 1 \
               --delay-ms 0 \
               --timestamp-from-file false \
               --retry-timeout 360000 \
               --sender-id ha_sender \
               --store-forward-dir /tmp/qdb-sf \
               --batch-size 10000 \
               --batches-per-transaction 10 \
               --probe-interval-ms 1000 \
               --zone eu-west-1 \
               --enterprise false"
```

This sender takes most of the trades sender's flags: `--addrs` (default `questdb:9000`),
`--token`, `--username`/`--password`, `--total-events`, `--num-senders`, `--delay-ms`,
`--csv` (default `./cisco_baseline_500gbps.csv.gz`), `--timestamp-from-file`,
`--seconds-offset`, `--retry-timeout`, and `--protocol qwp|ilp` (default `qwp`, QWP over
WebSocket with store-and-forward), plus the QWP-only `--sender-id`, `--store-forward-dir`,
`--batch-size`, `--batches-per-transaction`, `--probe-interval-ms`, `--zone`, and
`--enterprise`. It does not support `--protocol qwpudp`, `--rate`, `--connect-timeout-ms` or
`--close-flush-timeout-ms`. On completion it prints elapsed time
and rows/s, and it logs progress once a second. With QWP and a single worker each row is
stamped with the current microsecond client-side; ILP or multiple workers use `atNow()`.

Over QWP a **probe** thread polls `select timestamp from cisco_baseline limit -1` every
`--probe-interval-ms` (default `1000`, `0` disables) and prints the latest ingested
timestamp. Both the ingestion and query clients narrate connection loss and failover across
the `--addrs` host list (prefixed `[ingestion client ...]` and `[query client]`), and the
query client honors `--zone` (default `eu-west-1`, egress only). `--enterprise` requests
durable acks, which only QuestDB Enterprise supports. See the main [README](./README.md) for
full descriptions of every flag, the commit cadence, timestamp behaviour, failover
narration, and throughput notes.

Data originally from https://github.com/javier/cisco-ie-telemetry/tree/master.
The data is under the [Community Data License Agreement – Permissive, Version 1.0
](https://cdla.dev/permissive-1-0/)
