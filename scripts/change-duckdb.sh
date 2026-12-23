#!/bin/bash

# Script to update DuckDB version across configuration files and submodules
# Usage: ./scripts/change-duckdb.sh [--fast] <version>
# Example: ./scripts/change-duckdb.sh v1.5.0
#          ./scripts/change-duckdb.sh --fast v1.5.0

set -e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(dirname "$SCRIPT_DIR")"

# Parse arguments
FAST_MODE=false
if [ "$1" == "--fast" ] || [ "$1" == "-f" ]; then
    FAST_MODE=true
    shift
fi

# Function to display current version
show_current_version() {
    echo "Current DuckDB version:"

    if [ -d "$PROJECT_ROOT/duckdb" ] && [ -e "$PROJECT_ROOT/duckdb/.git" ]; then
        cd "$PROJECT_ROOT/duckdb"
        duckdb_version=$(git describe --tags --always --match 'v*' 2>/dev/null || git rev-parse --short HEAD 2>/dev/null || echo "unknown")
        echo "  duckdb submodule: $duckdb_version"
        cd "$PROJECT_ROOT"
    else
        echo "  duckdb submodule: not initialized"
    fi

    if [ -d "$PROJECT_ROOT/extension-ci-tools" ] && [ -e "$PROJECT_ROOT/extension-ci-tools/.git" ]; then
        cd "$PROJECT_ROOT/extension-ci-tools"
        tools_version=$(git describe --tags --always --match 'v*' 2>/dev/null || git rev-parse --short HEAD 2>/dev/null || echo "unknown")
        echo "  extension-ci-tools submodule: $tools_version"
        cd "$PROJECT_ROOT"
    else
        echo "  extension-ci-tools submodule: not initialized"
    fi

    exit 0
}

# Check arguments
if [ "$1" == "--current" ] || [ "$1" == "-c" ]; then
    show_current_version
fi

if [ -z "$1" ]; then
    echo "Error: Version not specified"
    echo "Usage: $0 [--fast] <version>"
    echo "  --fast, -f    Skip git fetch, use only local tags"
    echo "Example: $0 v1.5.0"
    echo "         $0 --fast v1.5.0"
    echo "Use --current to show current version"
    exit 1
fi

NEW_VERSION="$1"

echo "=========================================="
echo "Updating DuckDB version to: $NEW_VERSION"
if [ "$FAST_MODE" = true ]; then
    echo "Mode: FAST (skipping git fetch)"
fi
echo "=========================================="
echo ""

# Resolve both targets before changing either checkout.
SUBMODULES=(duckdb extension-ci-tools)
COMMITS=()
for submodule in "${SUBMODULES[@]}"; do
    directory="$PROJECT_ROOT/$submodule"
    if [ ! -e "$directory/.git" ]; then
        echo "Error: $submodule submodule not initialized" >&2
        exit 1
    fi
    if [ "$FAST_MODE" = false ]; then
        git -C "$directory" fetch --tags origin
    fi
    if ! commit=$(git -C "$directory" rev-parse --verify "$NEW_VERSION^{commit}"); then
        echo "Error: Version $NEW_VERSION not found in $submodule" >&2
        exit 1
    fi
    COMMITS+=("$commit")
done

for i in "${!SUBMODULES[@]}"; do
    git -C "$PROJECT_ROOT/${SUBMODULES[$i]}" checkout --detach "${COMMITS[$i]}"
done

echo "Completed: DuckDB version set to $NEW_VERSION"
echo "Update the Makefile release pin and commit the submodule revisions."
echo "Verify with: $0 --current"
