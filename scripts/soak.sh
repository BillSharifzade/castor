#!/usr/bin/env bash
# Run many simulator seeds against the correct implementation.
#   COUNT=20000 JOBS=4 scripts/soak.sh
set -euo pipefail
cd "$(dirname "$0")/.."
cargo build --release --quiet
exec target/release/castor soak --from "${FROM:-0}" --count "${COUNT:-2000}" --jobs "${JOBS:-4}"
