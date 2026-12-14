#!/bin/bash -e
#
# RPM %posttrans. It runs after the previous version's %postun on upgrade,
# which puts the symlink back when that older script deletes
# /usr/local/bin/snow unconditionally. It prints no hint: after_install.sh
# (%post) already did. Keep the symlink lines in sync with that script.
#
set -o pipefail

SNOWFLAKE_CLI_LINK=/usr/local/bin/snow
SNOWFLAKE_CLI_BIN=/usr/lib/snowflake/snowflake-cli/snow
rm -f ${SNOWFLAKE_CLI_LINK}
ln -s ${SNOWFLAKE_CLI_BIN} ${SNOWFLAKE_CLI_LINK}
