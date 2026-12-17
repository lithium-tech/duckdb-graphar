#!/bin/bash

set -euxo pipefail

# === Check graphar-cli installed ===
if ! command -v graphar &> /dev/null; then
    echo "graphar (cli) is required, please install it and retry" >&2
    exit 1
fi

# === Get Directory Paths ===
ROOTDIR=$(dirname "$(dirname "$(readlink -f "$0")")")
DUCKDB_BIN="$ROOTDIR/build/release/duckdb"
if [[ ! -x "$DUCKDB_BIN" ]]; then
    echo "Build the DuckDB GraphAr extension before generating test data" >&2
    exit 1
fi

process_graph() (
    local GRAPH_DIR=$1
    local GRAPH_NAME=$2
    local GRAPH_IMPORT_TEMPLATE=$GRAPH_DIR/import.script.git.yaml
    local GRAPH_IMPORT=$GRAPH_DIR/import.git.yaml
    local GRAPH_RESULT_DIR=$GRAPH_DIR/graphar
    local IMPORTED_GRAPH_INFO=$GRAPH_RESULT_DIR/$GRAPH_NAME.yaml
    local GRAPH_INFO_FILE=$GRAPH_RESULT_DIR/$GRAPH_NAME.graph.yaml
    trap 'rm -f -- "$GRAPH_IMPORT" "$IMPORTED_GRAPH_INFO"' EXIT

    # === Prepare files and directories to import ===
    mkdir -p "$GRAPH_RESULT_DIR"
    GRAPH_DIR="$GRAPH_DIR" perl -pe 's/\$DIR_PATH/$ENV{GRAPH_DIR}/g' "$GRAPH_IMPORT_TEMPLATE" > "$GRAPH_IMPORT"

    # Import rewrites physical files; an earlier manifest must not describe a partial import.
    rm -f -- "$GRAPH_INFO_FILE" "$IMPORTED_GRAPH_INFO"
    graphar import -c "$GRAPH_IMPORT"

    # All three Git fixtures have the same Person-knows-Person relation. Count the imported
    # snapshot, not input rows; the extension uses partition counts for this projection.
    local SQL_PATH=${IMPORTED_GRAPH_INFO//\'/\'\'}
    local EDGE_COUNT
    EDGE_COUNT=$("$DUCKDB_BIN" -bail -no-init -noheader -list -c \
        "SELECT count(*) FROM read_edges('$SQL_PATH', src='Person', type='knows', dst='Person');")
    if [[ ! "$EDGE_COUNT" =~ ^[0-9]+$ ]]; then
        echo "Invalid edge count for $IMPORTED_GRAPH_INFO" >&2
        return 1
    fi
    printf '\nextra_info:\n  - key: graphar_duck.edge_counts.v1\n    value: |-\n      [["Person","knows","Person",%s]]\n' \
        "$EDGE_COUNT" >> "$IMPORTED_GRAPH_INFO"
    mv "$IMPORTED_GRAPH_INFO" "$GRAPH_INFO_FILE"
)

process_graph "$ROOTDIR/data/snap-musae-github" Git
process_graph "$ROOTDIR/data/snap-musae-github-csv" Git
process_graph "$ROOTDIR/data/snap-musae-github-multichunk" GitMultichunk

echo "Successfully prepared test data."
