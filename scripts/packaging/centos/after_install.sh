#!/bin/bash -e
#
# RPM %post. build_packages.sh registers after_posttrans.sh as %posttrans, so
# the hint below prints once per install. Keep the symlink lines in sync with
# that script.
#
set -o pipefail

SNOWFLAKE_CLI_LINK=/usr/local/bin/snow
SNOWFLAKE_CLI_BIN=/usr/lib/snowflake/snowflake-cli/snow
rm -f ${SNOWFLAKE_CLI_LINK}
ln -s ${SNOWFLAKE_CLI_BIN} ${SNOWFLAKE_CLI_LINK}

# Printed last so a failed write cannot fail the install under bash -e.
cat <<'EOF' || true

Sign in with your browser using snow auth login (public preview).
To enable it, set an environment variable:
    export SNOWFLAKE_CLI_FEATURES_ENABLE_AUTH_COMMANDS=true
or add enable_auth_commands = true under [cli.features] in config.toml.
Then run:
    snow auth login <account>
EOF
