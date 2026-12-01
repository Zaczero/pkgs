#!/usr/bin/env bash
# The training corpus needs the server and PostGIS, not the integration-test tools.
exec bash "$(dirname "$0")/ci_before_test.sh" --training
