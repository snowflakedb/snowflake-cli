# Copyright (c) 2024 Snowflake Inc.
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

from __future__ import annotations

from typing import Optional

from snowflake.cli.api.exceptions import CliError
from snowflake.cli.api.identifiers import FQN
from snowflake.cli.api.sql_execution import SqlExecutionMixin


class PostgresManager(SqlExecutionMixin):
    def describe_instance_host(self, instance_name: str) -> str:
        """Return the host of a Postgres instance from DESCRIBE POSTGRES INSTANCE.

        DESCRIBE returns either property/value rows or a single row with a
        host column; both are accepted.
        """
        fqn = FQN.from_string(instance_name)
        cursor = self.execute_query(f"DESCRIBE POSTGRES INSTANCE {fqn.sql_identifier}")
        columns = [column.name.lower() for column in cursor.description]
        rows = [dict(zip(columns, row)) for row in cursor.fetchall()]

        host: Optional[str] = None
        for row in rows:
            if str(row.get("property", "")).lower() == "host":
                host = row.get("value")
            elif row.get("host"):
                host = row["host"]
        if not host:
            raise CliError(
                f"Could not find a host for Postgres instance {instance_name}. "
                "The instance may still be creating. Check it with "
                "SHOW POSTGRES INSTANCES, or pass --pg-host."
            )
        return str(host)
