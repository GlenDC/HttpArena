#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
docker build -t httparena-rama-tuned --target tuned ../rama
