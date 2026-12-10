#!/usr/bin/env bash
# Live blotter. Set your token first (export ILP_TOKEN=<token>), then: ./run_blotter.sh
# Edit the params below directly.
#
# As committed it targets the three-node cluster this was tested on (VPC-internal addresses,
# unreachable from anywhere else): replace --addr with your own hosts. core_price is created
# and fed by https://github.com/javier/fx-data-generator, and core_price_lv is a live view
# over it. ../blotter-demo/entrypoint.sh has a working CREATE LIVE VIEW to adapt, or point
# --table at core_price directly.

python blotter.py \
    --table core_price_lv \
    --where "symbol = 'EURUSD'" \
    --limit -10 \
    --rate 5 \
    --addr 172.31.42.41:9000,172.31.41.35:9000,10.0.0.8:9000 \
    --token "$ILP_TOKEN" \
    --tls-verify unsafe_off

# --- or run a full custom query instead (ignores --table/--where/--limit) ---
# python blotter.py \
#     --query "with x as (select * from core_price_lv where symbol = 'EURUSD' order by timestamp desc limit 50) select *, avg(bid_price) over (partition by symbol) as avg50 from x" \
#     --rate 5 \
#     --addr 172.31.42.41:9000,172.31.41.35:9000,10.0.0.8:9000 \
#     --token "$ILP_TOKEN" \
#     --tls-verify unsafe_off
