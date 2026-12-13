# Copyright (c) 2025 Snowflake Inc.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
# http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

RESULT_COLUMN_NAME = "SUCCESS"
OUTPUT_COLUMN_NAME = "STDOUT"
PROFILES_FILENAME = "profiles.yml"
# Project-root ignore file. dbt reads this with gitignore semantics during parse;
# snow dbt deploy must upload it because glob-based staging skips dotfiles.
DBTIGNORE_FILENAME = ".dbtignore"
# Higher-precedence profiles file. If present in --profiles-dir, this file is
# staged in preference to profiles.yml, under its own name. Mirrors the
# server-side DBT_PROJECTS_PROFILES_FILENAME default.
DBT_PROJECTS_PROFILES_FILENAME = "dbt_projects_profiles.yml"
SUPPORTED_DBT_VERSIONS_QUERY = "SELECT SYSTEM$SUPPORTED_DBT_VERSIONS()"
ENV_FILENAME = "env.yml"

# Server-side SQL keywords for the writeback / auto-compile properties and the
# per-run writeback clause on CREATE / ALTER / EXECUTE DBT PROJECT.
DEFAULT_WRITEBACK_PROPERTY = "DEFAULT_WRITEBACK"
AUTO_COMPILE_PROPERTY = "AUTO_COMPILE"
WRITEBACK_CLAUSE = "WRITEBACK"

# The CLI keeps no allow-list of dbt commands. Whatever command follows the
# project name is passed through to EXECUTE DBT PROJECT and validated
# server-side (see DbtExecuteGroup in commands.py).
