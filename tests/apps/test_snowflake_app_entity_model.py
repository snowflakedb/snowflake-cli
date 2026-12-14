# Copyright (c) 2026 Snowflake Inc.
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

import pytest
from pydantic import ValidationError
from snowflake.cli._plugins.apps.snowflake_app_entity_model import (
    ArtifactRepositoryReference,
    CodeStageReference,
    ComputePoolReference,
    ExternalAccessReference,
    SnowflakeAppEntityModel,
    SnowflakeAppMetaField,
)
from snowflake.cli.api.project.errors import SchemaValidationError
from snowflake.cli.api.utils.definition_rendering import render_definition_template


class TestSnowflakeAppEntityModel:
    def test_minimal_model(self):
        """Model can be created with only required fields."""
        model = SnowflakeAppEntityModel(
            type="snowflake-app",
            identifier="my_app",
            artifacts=["app/*"],
        )
        assert model.type == "snowflake-app"
        assert model.query_warehouse is None
        assert model.build_compute_pool is None
        assert model.service_compute_pool is None
        assert model.build_eai is None
        assert model.service_eai is None
        assert model.artifact_repository is None
        assert model.code_stage is None
        assert model.meta is None
        assert model.spcs_test_project_type is None

    def test_full_model(self):
        """Model can be created with all fields."""
        model = SnowflakeAppEntityModel(
            type="snowflake-app",
            identifier="my_app",
            artifacts=[{"src": "app/*", "dest": "./"}],
            query_warehouse="TEST_WH",
            build_compute_pool={
                "name": "BUILD_POOL",
                "schema": "MY_SCHEMA",
                "database": "MY_DB",
            },
            service_compute_pool={
                "name": "SERVICE_POOL",
                "schema": "MY_SCHEMA",
                "database": "MY_DB",
            },
            build_eai={"name": "BUILD_EAI"},
            service_eai={"name": "SERVICE_EAI"},
            artifact_repository={
                "name": "ARTIFACT_REPO",
                "schema": "MY_SCHEMA",
                "database": "MY_DB",
            },
            code_stage={"name": "MY_STAGE", "encryption_type": "SNOWFLAKE_SSE"},
            meta={"title": "My App", "description": "A test app", "icon": "icon.png"},
        )
        assert model.query_warehouse == "TEST_WH"
        assert model.build_compute_pool.name == "BUILD_POOL"
        assert model.build_compute_pool.schema_ == "MY_SCHEMA"
        assert model.build_compute_pool.database == "MY_DB"
        assert model.service_compute_pool.name == "SERVICE_POOL"
        assert model.service_compute_pool.schema_ == "MY_SCHEMA"
        assert model.service_compute_pool.database == "MY_DB"
        assert model.build_eai.name == "BUILD_EAI"
        assert model.service_eai.name == "SERVICE_EAI"
        assert model.artifact_repository.name == "ARTIFACT_REPO"
        assert model.artifact_repository.schema_ == "MY_SCHEMA"
        assert model.artifact_repository.database == "MY_DB"
        assert model.code_stage.name == "MY_STAGE"
        assert model.code_stage.encryption_type == "SNOWFLAKE_SSE"
        assert model.meta.title == "My App"
        assert model.meta.description == "A test app"
        assert model.meta.icon == "icon.png"

    @pytest.mark.parametrize("value", [None, "null"])
    def test_compute_pool_validator_none_values(self, value):
        """Compute pool validator accepts None and 'null' as None."""
        model = SnowflakeAppEntityModel(
            type="snowflake-app",
            identifier="my_app",
            artifacts=["app/*"],
            build_compute_pool=value,
            service_compute_pool=value,
        )
        assert model.build_compute_pool is None
        assert model.service_compute_pool is None

    def test_compute_pool_validator_dict_value(self):
        """Compute pool validator passes through dict values."""
        model = SnowflakeAppEntityModel(
            type="snowflake-app",
            identifier="my_app",
            artifacts=["app/*"],
            build_compute_pool={"name": "MY_POOL"},
        )
        assert model.build_compute_pool.name == "MY_POOL"

    def test_compute_pool_fields_hidden_from_json_schema(self):
        """The compute-pool fields stay functional but are excluded from the
        generated JSON schema (hidden/undocumented via SkipJsonSchema)."""
        properties = SnowflakeAppEntityModel.model_json_schema()["properties"]
        assert "build_compute_pool" not in properties
        assert "service_compute_pool" not in properties
        # Sibling fields remain documented.
        assert "query_warehouse" in properties

    @pytest.mark.parametrize("value", [None, "null"])
    def test_eai_validator_none_values(self, value):
        """EAI validator accepts None and 'null' as None."""
        model = SnowflakeAppEntityModel(
            type="snowflake-app",
            identifier="my_app",
            artifacts=["app/*"],
            build_eai=value,
            service_eai=value,
        )
        assert model.build_eai is None
        assert model.service_eai is None

    def test_eai_validator_dict_value(self):
        """EAI validator passes through dict values."""
        model = SnowflakeAppEntityModel(
            type="snowflake-app",
            identifier="my_app",
            artifacts=["app/*"],
            build_eai={"name": "MY_EAI"},
            service_eai={"name": "MY_SERVICE_EAI"},
        )
        assert model.build_eai.name == "MY_EAI"
        assert model.service_eai.name == "MY_SERVICE_EAI"

    def test_eai_validator_bare_string(self):
        """``build_eai: MY_EAI`` (bare string) is treated as the integration
        name. External access integrations are account-level objects, so no
        database/schema qualification is applied."""
        model = SnowflakeAppEntityModel(
            type="snowflake-app",
            identifier="my_app",
            artifacts=["app/*"],
            build_eai="MY_EAI",
            service_eai="MY_SERVICE_EAI",
        )
        assert model.build_eai.name == "MY_EAI"
        assert model.service_eai.name == "MY_SERVICE_EAI"

    def test_code_stage_defaults(self):
        """Code stage encryption_type defaults to SNOWFLAKE_SSE."""
        model = SnowflakeAppEntityModel(
            type="snowflake-app",
            identifier="my_app",
            artifacts=["app/*"],
            code_stage={"name": "MY_STAGE"},
        )
        assert model.code_stage.encryption_type == "SNOWFLAKE_SSE"

    def test_code_stage_as_bare_name_string(self):
        """``code_stage: MY_STAGE`` (bare string) is accepted for
        backwards-compatibility — db/schema are resolved to the app's
        db/schema at deploy time."""
        model = SnowflakeAppEntityModel(
            type="snowflake-app",
            identifier="my_app",
            artifacts=["app/*"],
            code_stage="MY_STAGE",
        )
        assert model.code_stage.name == "MY_STAGE"
        assert model.code_stage.database is None
        assert model.code_stage.schema_ is None

    def test_code_stage_as_fully_qualified_identifier(self):
        """``code_stage: DB.SCHEMA.STAGE`` is parsed into its components."""
        model = SnowflakeAppEntityModel(
            type="snowflake-app",
            identifier="my_app",
            artifacts=["app/*"],
            code_stage="MY_DB.MY_SCHEMA.MY_STAGE",
        )
        assert model.code_stage.name == "MY_STAGE"
        assert model.code_stage.schema_ == "MY_SCHEMA"
        assert model.code_stage.database == "MY_DB"

    def test_code_stage_as_schema_qualified_identifier(self):
        """``code_stage: SCHEMA.STAGE`` fills schema_ only."""
        model = SnowflakeAppEntityModel(
            type="snowflake-app",
            identifier="my_app",
            artifacts=["app/*"],
            code_stage="MY_SCHEMA.MY_STAGE",
        )
        assert model.code_stage.name == "MY_STAGE"
        assert model.code_stage.schema_ == "MY_SCHEMA"
        assert model.code_stage.database is None

    def test_code_stage_dict_with_db_and_schema(self):
        """Dict form with explicit database/schema is supported."""
        model = SnowflakeAppEntityModel(
            type="snowflake-app",
            identifier="my_app",
            artifacts=["app/*"],
            code_stage={
                "name": "MY_STAGE",
                "database": "MY_DB",
                "schema": "MY_SCHEMA",
            },
        )
        assert model.code_stage.name == "MY_STAGE"
        assert model.code_stage.database == "MY_DB"
        assert model.code_stage.schema_ == "MY_SCHEMA"

    @pytest.mark.parametrize("field", ["code_stage", "code_workspace"])
    def test_code_storage_dict_with_fully_qualified_name(self, field):
        """``name: DB.SCHEMA.NAME`` in the dict form is split into its
        components, like the string form, instead of naming one object
        ``"DB.SCHEMA.NAME"``."""
        model = SnowflakeAppEntityModel(
            type="snowflake-app",
            identifier="my_app",
            artifacts=["app/*"],
            **{field: {"name": "MY_DB.MY_SCHEMA.MY_STAGE"}},
        )
        ref = getattr(model, field)
        assert ref.name == "MY_STAGE"
        assert ref.schema_ == "MY_SCHEMA"
        assert ref.database == "MY_DB"

    def test_code_stage_dict_with_schema_qualified_name(self):
        model = SnowflakeAppEntityModel(
            type="snowflake-app",
            identifier="my_app",
            artifacts=["app/*"],
            code_stage={
                "name": "MY_SCHEMA.MY_STAGE",
                "encryption_type": "SNOWFLAKE_FULL",
            },
        )
        assert model.code_stage.name == "MY_STAGE"
        assert model.code_stage.schema_ == "MY_SCHEMA"
        assert model.code_stage.database is None
        assert model.code_stage.encryption_type == "SNOWFLAKE_FULL"

    def test_code_stage_dict_with_quoted_dotted_name_is_kept(self):
        """A quoted name is one identifier, dots included."""
        model = SnowflakeAppEntityModel(
            type="snowflake-app",
            identifier="my_app",
            artifacts=["app/*"],
            code_stage={
                "name": '"MY.STAGE"',
                "database": "MY_DB",
                "schema": "MY_SCHEMA",
            },
        )
        assert model.code_stage.name == '"MY.STAGE"'
        assert model.code_stage.database == "MY_DB"
        assert model.code_stage.schema_ == "MY_SCHEMA"

    def test_code_stage_dict_with_qualified_name_and_schema_rejected(self):
        with pytest.raises(ValidationError, match="already qualified"):
            SnowflakeAppEntityModel(
                type="snowflake-app",
                identifier="my_app",
                artifacts=["app/*"],
                code_stage={"name": "MY_DB.MY_SCHEMA.MY_STAGE", "schema": "OTHER"},
            )

    def test_code_stage_dict_with_qualified_name_and_matching_parts(self):
        """A database/schema that matches the qualified name is accepted."""
        model = SnowflakeAppEntityModel(
            type="snowflake-app",
            identifier="my_app",
            artifacts=["app/*"],
            code_stage={
                "name": "MY_DB.MY_SCHEMA.MY_STAGE",
                "database": "MY_DB",
                "schema": "MY_SCHEMA",
            },
        )
        assert model.code_stage.name == "MY_STAGE"
        assert model.code_stage.database == "MY_DB"
        assert model.code_stage.schema_ == "MY_SCHEMA"

    def test_code_stage_dict_with_invalid_name_rejected(self):
        with pytest.raises(ValidationError):
            SnowflakeAppEntityModel(
                type="snowflake-app",
                identifier="my_app",
                artifacts=["app/*"],
                code_stage={"name": "MY_DB.MY STAGE"},
            )

    def test_meta_field_defaults(self):
        """Meta field sub-fields default to None."""
        model = SnowflakeAppEntityModel(
            type="snowflake-app",
            identifier="my_app",
            artifacts=["app/*"],
            meta={},
        )
        assert model.meta.title is None
        assert model.meta.description is None
        assert model.meta.icon is None

    def test_spcs_test_project_type_strips_whitespace(self):
        model = SnowflakeAppEntityModel(
            type="snowflake-app",
            identifier="my_app",
            artifacts=["app/*"],
            spcs_test_project_type="  nextjs  ",
        )
        assert model.spcs_test_project_type == "nextjs"

    @pytest.mark.parametrize("value", [None, "null"])
    def test_spcs_test_project_type_allows_null_values(self, value):
        model = SnowflakeAppEntityModel(
            type="snowflake-app",
            identifier="my_app",
            artifacts=["app/*"],
            spcs_test_project_type=value,
        )
        assert model.spcs_test_project_type is None

    def test_code_storage_mutually_exclusive(self):
        """``code_stage`` and ``code_workspace`` cannot both be set."""
        with pytest.raises(ValueError, match="code_stage or code_workspace, not both"):
            SnowflakeAppEntityModel(
                type="snowflake-app",
                identifier="my_app",
                artifacts=["app/*"],
                code_stage={"name": "MY_STAGE"},
                code_workspace={"name": "MY_WORKSPACE"},
            )

    @pytest.mark.parametrize(
        "field", ["compute_resource", "url_prefix", "health_check"]
    )
    def test_cng_fields_are_rejected(self, field):
        """CNG is an app.yml v2 feature only. The v1 entity model has no
        ``compute_resource`` / ``url_prefix`` / ``health_check``, and
        ``extra="forbid"`` means a snowflake.yml cannot smuggle them in."""
        with pytest.raises(ValueError, match="Extra inputs are not permitted"):
            SnowflakeAppEntityModel(
                type="snowflake-app",
                identifier="my_app",
                artifacts=["app/*"],
                **{field: "SERVERLESS"},
            )


class TestSnowflakeAppInProjectDefinition:
    def test_snowflake_app_entity_in_project_definition(self):
        """snowflake-app entity can be parsed from a project definition."""
        definition_input = {
            "definition_version": "2",
            "entities": {
                "my_app": {
                    "type": "snowflake-app",
                    "identifier": "MY_APP",
                    "artifacts": [{"src": "app/*", "dest": "./"}],
                    "query_warehouse": "TEST_WH",
                    "build_compute_pool": {"name": "BUILD_POOL"},
                    "service_compute_pool": {"name": "SERVICE_POOL"},
                    "code_stage": {"name": "MY_STAGE"},
                }
            },
        }
        result = render_definition_template(definition_input, {})
        project = result.project_definition
        entity = project.entities["my_app"]
        assert entity.type == "snowflake-app"
        assert entity.query_warehouse == "TEST_WH"
        assert entity.build_compute_pool.name == "BUILD_POOL"
        assert entity.service_compute_pool.name == "SERVICE_POOL"
        assert entity.code_stage.name == "MY_STAGE"

    def test_snowflake_app_minimal_project_definition(self):
        """snowflake-app with minimal config can be parsed."""
        definition_input = {
            "definition_version": "2",
            "entities": {
                "my_app": {
                    "type": "snowflake-app",
                    "identifier": "MY_APP",
                    "artifacts": ["app/*"],
                }
            },
        }
        result = render_definition_template(definition_input, {})
        project = result.project_definition
        entity = project.entities["my_app"]
        assert entity.type == "snowflake-app"
        assert entity.query_warehouse is None

    def test_snowflake_app_with_null_compute_pools(self):
        """snowflake-app handles null compute pool values in YAML."""
        definition_input = {
            "definition_version": "2",
            "entities": {
                "my_app": {
                    "type": "snowflake-app",
                    "identifier": "MY_APP",
                    "artifacts": ["app/*"],
                    "build_compute_pool": None,
                    "service_compute_pool": None,
                }
            },
        }
        result = render_definition_template(definition_input, {})
        project = result.project_definition
        entity = project.entities["my_app"]
        assert entity.build_compute_pool is None
        assert entity.service_compute_pool is None

    def test_snowflake_app_with_database_schema_on_references(self):
        """snowflake-app handles database/schema on reference fields."""
        definition_input = {
            "definition_version": "2",
            "entities": {
                "my_app": {
                    "type": "snowflake-app",
                    "identifier": "MY_APP",
                    "artifacts": ["app/*"],
                    "build_compute_pool": {
                        "name": "BUILD_POOL",
                        "schema": "POOL_SCHEMA",
                        "database": "POOL_DB",
                    },
                    "service_compute_pool": {
                        "name": "SERVICE_POOL",
                        "schema": "SVC_SCHEMA",
                        "database": "SVC_DB",
                    },
                    "build_eai": {"name": "BUILD_EAI"},
                    "service_eai": {"name": "SERVICE_EAI"},
                    "artifact_repository": {
                        "name": "ARTIFACT_REPO",
                        "schema": "REPO_SCHEMA",
                        "database": "REPO_DB",
                    },
                }
            },
        }
        result = render_definition_template(definition_input, {})
        project = result.project_definition
        entity = project.entities["my_app"]
        assert entity.build_compute_pool.name == "BUILD_POOL"
        assert entity.build_compute_pool.schema_ == "POOL_SCHEMA"
        assert entity.build_compute_pool.database == "POOL_DB"
        assert entity.service_compute_pool.name == "SERVICE_POOL"
        assert entity.service_compute_pool.schema_ == "SVC_SCHEMA"
        assert entity.service_compute_pool.database == "SVC_DB"
        assert entity.build_eai.name == "BUILD_EAI"
        assert entity.service_eai.name == "SERVICE_EAI"
        assert entity.artifact_repository.name == "ARTIFACT_REPO"
        assert entity.artifact_repository.schema_ == "REPO_SCHEMA"
        assert entity.artifact_repository.database == "REPO_DB"

    def test_snowflake_app_with_meta(self):
        """snowflake-app handles meta fields including title, description, icon."""
        definition_input = {
            "definition_version": "2",
            "entities": {
                "my_app": {
                    "type": "snowflake-app",
                    "identifier": "MY_APP",
                    "artifacts": ["app/*"],
                    "meta": {
                        "title": "My App Title",
                        "description": "My App Description",
                        "icon": "icon.png",
                    },
                }
            },
        }
        result = render_definition_template(definition_input, {})
        project = result.project_definition
        entity = project.entities["my_app"]
        assert entity.meta.title == "My App Title"
        assert entity.meta.description == "My App Description"
        assert entity.meta.icon == "icon.png"

    def test_snowflake_app_with_spcs_test_project_type_override(self):
        definition_input = {
            "definition_version": "2",
            "entities": {
                "my_app": {
                    "type": "snowflake-app",
                    "identifier": "MY_APP",
                    "artifacts": ["app/*"],
                    "spcs_test_project_type": "  nextjs  ",
                }
            },
        }
        result = render_definition_template(definition_input, {})
        project = result.project_definition
        entity = project.entities["my_app"]
        assert entity.spcs_test_project_type == "nextjs"

    @pytest.mark.parametrize("field", ["code_stage", "code_workspace"])
    @pytest.mark.parametrize(
        "name, database, schema",
        [
            ("MY_DB.MY_SCHEMA.MY_STORAGE", "MY_DB", "MY_SCHEMA"),
            ("MY_SCHEMA.MY_STORAGE", None, "MY_SCHEMA"),
        ],
    )
    def test_qualified_code_storage_name_in_project_definition(
        self, field, name, database, schema
    ):
        """Rendering validates the definition twice and merges the user's
        values back in between, so the split must survive the second pass."""
        definition_input = {
            "definition_version": "2",
            "entities": {
                "my_app": {
                    "type": "snowflake-app",
                    "identifier": "MY_APP",
                    "artifacts": ["app/*"],
                    field: {"name": name},
                }
            },
        }
        result = render_definition_template(definition_input, {})
        ref = getattr(result.project_definition.entities["my_app"], field)
        assert ref.name == "MY_STORAGE"
        assert ref.database == database
        assert ref.schema_ == schema

    def test_qualified_code_stage_name_with_conflicting_schema_in_project_definition(
        self,
    ):
        definition_input = {
            "definition_version": "2",
            "entities": {
                "my_app": {
                    "type": "snowflake-app",
                    "identifier": "MY_APP",
                    "artifacts": ["app/*"],
                    "code_stage": {
                        "name": "MY_DB.MY_SCHEMA.MY_STAGE",
                        "schema": "OTHER",
                    },
                }
            },
        }
        with pytest.raises(SchemaValidationError, match="conflicts with schema"):
            render_definition_template(definition_input, {})


class TestSubModels:
    def test_compute_pool_reference(self):
        ref = ComputePoolReference(name="MY_POOL")
        assert ref.name == "MY_POOL"
        assert ref.schema_ is None
        assert ref.database is None

    def test_compute_pool_reference_with_database_schema(self):
        ref = ComputePoolReference(name="MY_POOL", schema="MY_SCHEMA", database="MY_DB")
        assert ref.name == "MY_POOL"
        assert ref.schema_ == "MY_SCHEMA"
        assert ref.database == "MY_DB"

    def test_compute_pool_reference_optional_name(self):
        ref = ComputePoolReference()
        assert ref.name is None
        assert ref.schema_ is None
        assert ref.database is None

    def test_external_access_reference(self):
        ref = ExternalAccessReference(name="MY_EAI")
        assert ref.name == "MY_EAI"

    def test_external_access_reference_rejects_database_schema(self):
        """EAIs are account-level objects, so database/schema are not accepted."""
        with pytest.raises(ValueError):
            ExternalAccessReference(name="MY_EAI", schema="MY_SCHEMA", database="MY_DB")

    def test_artifact_repository_reference(self):
        ref = ArtifactRepositoryReference(name="MY_REPO")
        assert ref.name == "MY_REPO"
        assert ref.schema_ is None
        assert ref.database is None

    def test_artifact_repository_reference_with_database_schema(self):
        ref = ArtifactRepositoryReference(
            name="MY_REPO", schema="MY_SCHEMA", database="MY_DB"
        )
        assert ref.name == "MY_REPO"
        assert ref.schema_ == "MY_SCHEMA"
        assert ref.database == "MY_DB"

    def test_code_stage_reference(self):
        ref = CodeStageReference(name="MY_STAGE")
        assert ref.name == "MY_STAGE"
        assert ref.encryption_type == "SNOWFLAKE_SSE"

    def test_code_stage_reference_custom_encryption(self):
        ref = CodeStageReference(name="MY_STAGE", encryption_type="SNOWFLAKE_FULL")
        assert ref.encryption_type == "SNOWFLAKE_FULL"

    def test_snowflake_app_meta_field(self):
        meta = SnowflakeAppMetaField(title="Title", description="Desc", icon="icon.png")
        assert meta.title == "Title"
        assert meta.description == "Desc"
        assert meta.icon == "icon.png"

    def test_snowflake_app_meta_field_defaults(self):
        meta = SnowflakeAppMetaField()
        assert meta.title is None
        assert meta.description is None
        assert meta.icon is None
