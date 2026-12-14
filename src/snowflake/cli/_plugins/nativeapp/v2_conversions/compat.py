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

import inspect
import os
from enum import Enum
from functools import wraps
from pathlib import Path
from typing import Optional, Type, TypeVar

import typer
from click import ClickException
from snowflake.cli._plugins.apps.app_yml import APP_YML_FILENAME, load_app_yml
from snowflake.cli._plugins.nativeapp.entities.application import ApplicationEntityModel
from snowflake.cli._plugins.nativeapp.entities.application_package import (
    ApplicationPackageEntityModel,
)
from snowflake.cli.api.cli_global_context import (
    get_cli_context,
    get_cli_context_manager,
)
from snowflake.cli.api.commands.decorators import _options_decorator_factory
from snowflake.cli.api.console import cli_console
from snowflake.cli.api.project.definition_conversion import (
    convert_project_definition_to_v2,
)
from snowflake.cli.api.project.schemas.entities.common import EntityModelBase
from snowflake.cli.api.project.schemas.project_definition import (
    DefinitionV20,
    ProjectDefinition,
    ProjectDefinitionV1,
)
from snowflake.cli.api.secure_path import SecurePath


class AppFlow(str, Enum):
    """Identifies which app-family flow a shared ``snow app`` command should run.

    ``NATIVE_APP`` covers the Native App flow (``application`` /
    ``application package`` entities); ``SNOWFLAKE_APP`` covers the newer
    container-based Snowflake App Runtime flow (``snowflake-app`` entities).
    """

    NATIVE_APP = "native_app"
    SNOWFLAKE_APP = "snowflake_app"


NATIVE_APP_ENTITY_TYPES = {"application", "application package"}
SNOWFLAKE_APP_ENTITY_TYPES = {"snowflake-app"}


def _detection_project_root() -> Path:
    """Return the directory to look in for ``app.yml`` during flow routing.

    Mirrors :class:`DefinitionManager`'s root resolution: the ``-p/--project``
    path when provided, otherwise the current working directory. This keeps
    ``app.yml`` detection consistent with where ``snowflake.yml`` would be
    read from.
    """
    project_path_arg = get_cli_context_manager().project_path_arg
    return Path(os.path.abspath(project_path_arg) if project_path_arg else os.getcwd())


def project_uses_app_yml() -> bool:
    """Return ``True`` when the project is driven by an ``app.yml`` (version 2).

    Such a project is a Snowflake App Runtime project regardless of whether a
    ``snowflake.yml`` is also present — ``app.yml`` takes precedence and
    ``snowflake.yml`` is ignored for the SAR flow. A malformed ``app.yml``
    raises (via :func:`load_app_yml`) rather than silently falling back.
    """
    return load_app_yml(_detection_project_root()) is not None


_MIGRATE_TO_APP_YML_URL = (
    "https://docs.snowflake.com/en/developer-guide/snowflake-app-runtime/"
    "migrate-to-app-yml"
)


def _warn_snowflake_app_legacy_layout(project_root: Path) -> None:
    """Warn that this Snowflake App Runtime project uses a deprecated layout.

    Only the ``snowflake.yml`` flow calls this, and that flow runs only when no
    ``app.yml`` (version 2) drives the project, so an ``app.yml`` found here is
    a version-less or ``version: 1`` build-only manifest.
    """
    if SecurePath(project_root / APP_YML_FILENAME).is_file():
        layout = "snowflake.yml and an app.yml without version: 2"
        action = (
            "Add version: 2 to app.yml and move the deployment settings from "
            "snowflake.yml into it."
        )
    else:
        layout = "snowflake.yml"
        action = "Move the deployment settings to an app.yml with version: 2."
    cli_console.stderr_warning(
        f"Configuring a Snowflake App Runtime project with {layout} is deprecated "
        "and will stop being supported in an upcoming version of Snowflake CLI. "
        f"{action} See {_MIGRATE_TO_APP_YML_URL}"
    )


def set_app_flow(flow: AppFlow) -> None:
    """Record the resolved ``snow app`` product flow on the CLI context so
    telemetry (see ``CLITelemetryField.APP_FLOW``) can distinguish Native App
    invocations from Snowflake App Runtime invocations.

    Safe to call multiple times; the last call wins.
    """
    get_cli_context_manager().app_flow = flow.value


APP_AND_PACKAGE_OPTIONS = [
    inspect.Parameter(
        "package_entity_id",
        inspect.Parameter.KEYWORD_ONLY,
        annotation=Optional[str],
        default=typer.Option(
            default="",
            help="(Native App only) The ID of the package entity on which to operate when the definition_version is 2 or higher.",
        ),
    ),
    inspect.Parameter(
        "app_entity_id",
        inspect.Parameter.KEYWORD_ONLY,
        annotation=Optional[str],
        default=typer.Option(
            default="",
            help="(Native App only) The ID of the application entity on which to operate when the definition_version is 2 or higher.",
        ),
    ),
]


APP_FLOW_ROUTING_OPTIONS = APP_AND_PACKAGE_OPTIONS + [
    inspect.Parameter(
        "entity_id",
        inspect.Parameter.KEYWORD_ONLY,
        annotation=Optional[str],
        default=typer.Option(
            default="",
            help="(Snowflake App Runtime only) The ID of the snowflake-app entity on which to operate. Required if multiple snowflake-app entities exist.",
        ),
    ),
]


def _find_app_and_package_entities(
    v2_definition: DefinitionV20,
    package_entity_id: str,
    app_entity_id: str,
    app_required: bool,
):
    # Determine the application entity to convert, there can be zero or one
    app_definition = find_entity(
        v2_definition,
        ApplicationEntityModel,
        app_entity_id,
        disambiguation_option="--app-entity-id",
        required=app_required,
    )
    # Infer or verify the package if we have an app entity to convert
    if app_definition:
        target_package = app_definition.from_.target
        if package_entity_id:
            # If the user specified a package entity ID,
            # check that the app entity targets the user-specified package entity
            # if the app entity is used by the command being run
            if target_package != package_entity_id and app_required:
                raise ClickException(
                    f"The application entity {app_definition.entity_id} does not "
                    f"target the application package entity {package_entity_id}. Either"
                    f"use --package-entity-id {target_package} to target the correct package entity, "
                    f"or omit the --package-entity-id flag to automatically use the package entity "
                    f"that the application entity targets."
                )
        elif target_package in v2_definition.get_entities_by_type(
            ApplicationPackageEntityModel.get_type()
        ):
            # If the user didn't target a specific package entity, use the one the app entity targets
            package_entity_id = target_package
    # Determine the package entity to convert, there must be one
    app_package_definition = find_entity(
        v2_definition,
        ApplicationPackageEntityModel,
        package_entity_id,
        disambiguation_option="--package-entity-id",
        required=True,
    )
    assert app_package_definition is not None  # satisfy mypy
    return app_definition, app_package_definition


T = TypeVar("T", bound=EntityModelBase)


def find_entity(
    project_definition: DefinitionV20,
    entity_class: Type[T],
    entity_id: str,
    disambiguation_option: str,
    required: bool,
) -> T | None:
    """
    Find an entity of the specified type in the project definition file.

    If an ID is passed, only that entity will be considered,
    otherwise look for a single entity of the specified type.

    If there are multiple entities of the specified type,
    the user must specify which one to use using the CLI option
    named in the disambiguation_option parameter.

    If no entity is found, an error is raised if required is True,
    otherwise None is returned.
    """

    entity_type = entity_class.get_type()
    entities = project_definition.get_entities_by_type(entity_type)

    entity: Optional[T] = None

    if entity_id:
        # If we're looking for a specific entity, use that one directly
        entity = entities.get(entity_id)
    elif len(entities) == 1:
        # Otherwise, if there is only one entity, fall back to that one
        entity = next(iter(entities.values()))
    elif len(entities) > 1 and required:
        # If there are multiple entities and it's required,
        # the user must specify which one to use
        raise ClickException(
            f"More than one {entity_type} entity exists in the project definition file, "
            f"specify {disambiguation_option} to choose which one to operate on."
        )

    # If we don't have a package entity to convert, error out if it's required
    if not entity and required:
        with_id = f'with ID "{entity_id}" ' if entity_id else ""
        raise ClickException(
            f"Could not find an {entity_type} entity {with_id}in the project definition file."
        )

    return entity


def force_project_definition_v2(
    *, single_app_and_package: bool = True, app_required: bool = False
):
    """
    A command decorator that forces the project definition to be converted to v2.

    If a v1 definition is found, it is converted to v2 in-memory and the global context
    is updated with the new definition object.

    If a v2 definition is already found, it is used as-is, optionally limiting the number
    of application and package entities to one each (true by default).

    Assumes with_project_definition() has already been called.
    """

    def decorator(func):
        @wraps(func)
        def wrapper(*args, **kwargs):
            cli_context = get_cli_context()
            original_pdf: Optional[ProjectDefinition] = cli_context.project_definition
            if not original_pdf:
                raise ValueError(
                    "Project definition could not be found. "
                    "The single_app_and_package() command decorator assumes "
                    "that with_project_definition() was called before it."
                )
            if isinstance(original_pdf, ProjectDefinitionV1):
                pdfv2 = convert_project_definition_to_v2(
                    cli_context.project_root,
                    original_pdf,
                    accept_templates=False,  # Templates should all be rendered by now
                    template_context=None,  # Force inclusion of all fields
                    in_memory=True,  # Convert the definition knowing it will be used immediately
                )
                for entity_id, entity in pdfv2.entities.items():
                    # Backfill kwargs for the command to use,
                    # there can only be one entity of each type
                    is_package = isinstance(entity, ApplicationPackageEntityModel)
                    key = "package_entity_id" if is_package else "app_entity_id"
                    kwargs[key] = entity_id

                cm = get_cli_context_manager()

                # Override the project definition so that the command operates on the new entities
                cm.override_project_definition = pdfv2
            elif single_app_and_package:
                package_entity_id = kwargs.get("package_entity_id", "")
                app_entity_id = kwargs.get("app_entity_id", "")
                app_definition, app_package_definition = _find_app_and_package_entities(
                    original_pdf, package_entity_id, app_entity_id, app_required
                )
                entities_to_keep = {app_package_definition.entity_id}
                kwargs["package_entity_id"] = app_package_definition.entity_id
                if app_definition:
                    entities_to_keep.add(app_definition.entity_id)
                    kwargs["app_entity_id"] = app_definition.entity_id
                for entity_id in list(original_pdf.entities):
                    entity_type = original_pdf.entities[entity_id].type.lower()
                    if (
                        entity_type in ["application", "application package"]
                        and entity_id not in entities_to_keep
                    ):
                        # This happens after templates are rendered,
                        # so we can safely remove the entity
                        del original_pdf.entities[entity_id]
            # All paths above either converted a v1 PDF (always Native App)
            # or resolved Native App entities (raising on a snowflake-app
            # project). Stamp the flow only after that resolution succeeds
            # so failed lookups don't mis-attribute a snowflake-app project
            # as native_app in the error event.
            set_app_flow(AppFlow.NATIVE_APP)
            return func(*args, **kwargs)

        if single_app_and_package:
            # Add the --app-entity-id and --package-entity-id options to the command
            return _options_decorator_factory(
                wrapper, additional_options=APP_AND_PACKAGE_OPTIONS
            )
        return wrapper

    return decorator


def _project_entity_types(project_definition: ProjectDefinition) -> set[str]:
    """Return the set of entity ``type`` strings present in the project definition."""
    if not hasattr(project_definition, "entities"):
        return set()
    return {
        str(getattr(entity, "type", "")).lower()
        for entity in project_definition.entities.values()
        if getattr(entity, "type", None) is not None
    }


def has_snowflake_app_entities_only(
    project_definition: Optional[ProjectDefinition],
) -> bool:
    """Return True when the project contains only ``snowflake-app`` entities.

    Used by Native-App-only commands to produce clear errors when invoked
    against a Snowflake App Runtime project.
    """
    if project_definition is None:
        return False
    types = _project_entity_types(project_definition)
    if not types:
        return False
    return types.issubset(SNOWFLAKE_APP_ENTITY_TYPES)


def native_app_only(command: str):
    """Decorator that raises a clear error when a Native-App-only command is
    invoked against a project that contains only ``snowflake-app`` entities.

    Must be applied **above** ``force_project_definition_v2()`` so the guard
    runs before entity resolution complains about missing application /
    application package entities.

    Assumes ``with_project_definition()`` has already been applied.
    """

    def decorator(func):
        @wraps(func)
        def wrapper(*args, **kwargs):
            project = get_cli_context().project_definition
            if has_snowflake_app_entities_only(project):
                raise ClickException(
                    f"'snow app {command}' is only available for Native App "
                    f"projects (entity types: application, application "
                    f"package). Your project contains snowflake-app entities."
                )
            # Defensive: if the guard passed, this command is Native-App-only.
            set_app_flow(AppFlow.NATIVE_APP)
            return func(*args, **kwargs)

        return wrapper

    return decorator


def _detect_flow_from_project(
    project_definition: DefinitionV20,
    *,
    entity_id: str,
    package_entity_id: str,
    app_entity_id: str,
) -> AppFlow:
    """Decide which AppFlow a command should run for this project.

    Resolution order (matches the plan's hybrid strategy):
      1. ``--package-entity-id`` or ``--app-entity-id`` provided -> Native App.
      2. ``--entity-id`` provided -> look up that entity's type to decide.
      3. Otherwise scan all entities; a single flow type wins. Mixed flows
         raise a :class:`ClickException` asking the user to disambiguate.
    """
    if package_entity_id or app_entity_id:
        return AppFlow.NATIVE_APP

    entities = getattr(project_definition, "entities", {}) or {}

    if entity_id:
        entity = entities.get(entity_id)
        if entity is not None:
            entity_type = str(getattr(entity, "type", "")).lower()
            if entity_type in NATIVE_APP_ENTITY_TYPES:
                return AppFlow.NATIVE_APP
            if entity_type in SNOWFLAKE_APP_ENTITY_TYPES:
                return AppFlow.SNOWFLAKE_APP
            raise ClickException(
                f"Entity '{entity_id}' has type '{entity_type}', which is not "
                f"supported by 'snow app' commands."
            )
        # Entity id was passed but does not exist in the project. Fall
        # through to the project-wide entity-type scan below so we can
        # still route to the flow whose entity types are actually present
        # (e.g. a mistyped --entity-id in a snowflake-app-only project
        # routes to SNOWFLAKE_APP, whose per-flow handler then produces
        # a specific "entity X not found" error in the right flow).

    types = _project_entity_types(project_definition)
    has_native = bool(types & NATIVE_APP_ENTITY_TYPES)
    has_snowflake = bool(types & SNOWFLAKE_APP_ENTITY_TYPES)

    if has_native and has_snowflake:
        raise ClickException(
            "Project contains both Native App entities "
            "(application / application package) and Snowflake App Runtime entities "
            "(snowflake-app). Specify --entity-id (for a Snowflake App Runtime entity) "
            "or --package-entity-id / --app-entity-id (for a Native App entity) "
            "to select which entity to operate on."
        )
    if has_snowflake:
        return AppFlow.SNOWFLAKE_APP
    # Default (including "no entities", which the Native App resolver will
    # turn into its own clearer error) is the Native App flow.
    return AppFlow.NATIVE_APP


def with_app_flow_routing(
    *, single_app_and_package: bool = True, app_required: bool = False
):
    """Command decorator that routes between Native App and Snowflake App Runtime flows.

    Used by shared ``snow app`` subcommands (bundle, deploy, validate, open,
    events, teardown) that need to accept entity IDs for both flows and
    dispatch at runtime based on the entity types in ``snowflake.yml``.

    At decoration time it injects the ``--package-entity-id``,
    ``--app-entity-id``, and ``--entity-id`` CLI options onto the command.

    At runtime it:
      - Converts v1 project definitions to v2 (always Native App flow).
      - Detects which flow to run using the hybrid strategy in
        :func:`_detect_flow_from_project`.
      - For the Native App flow, runs the same entity resolution as
        :func:`force_project_definition_v2` (pruning non-selected
        application / application package entities).
      - Injects ``app_flow`` into kwargs so the handler can branch.

    Assumes ``with_project_definition()`` has already been applied.
    """

    def decorator(func):
        @wraps(func)
        def wrapper(*args, **kwargs):
            cli_context = get_cli_context()

            # An ``app.yml`` (version 2) makes this a Snowflake App Runtime
            # project and takes precedence over ``snowflake.yml``: route to the
            # SNOWFLAKE_APP flow without requiring (or reading) ``snowflake.yml``.
            # When both files exist, ``snowflake.yml`` is ignored for the SAR
            # flow. Marking the project definition optional lets downstream code
            # resolve ``project_root`` even when no ``snowflake.yml`` is present.
            if project_uses_app_yml():
                get_cli_context_manager().project_is_optional = True
                set_app_flow(AppFlow.SNOWFLAKE_APP)
                kwargs["app_flow"] = AppFlow.SNOWFLAKE_APP
                return func(*args, **kwargs)

            original_pdf: Optional[ProjectDefinition] = cli_context.project_definition
            if not original_pdf:
                raise ValueError(
                    "Project definition could not be found. "
                    "with_app_flow_routing() assumes with_project_definition() "
                    "was called before it."
                )

            entity_id = kwargs.get("entity_id", "") or ""
            package_entity_id = kwargs.get("package_entity_id", "") or ""
            app_entity_id = kwargs.get("app_entity_id", "") or ""

            if isinstance(original_pdf, ProjectDefinitionV1):
                # V1 definitions are always Native App -- convert in-place.
                pdfv2 = convert_project_definition_to_v2(
                    cli_context.project_root,
                    original_pdf,
                    accept_templates=False,
                    template_context=None,
                    in_memory=True,
                )
                for entity_id_, entity in pdfv2.entities.items():
                    is_package = isinstance(entity, ApplicationPackageEntityModel)
                    key = "package_entity_id" if is_package else "app_entity_id"
                    kwargs[key] = entity_id_

                get_cli_context_manager().override_project_definition = pdfv2
                kwargs["app_flow"] = AppFlow.NATIVE_APP
                set_app_flow(AppFlow.NATIVE_APP)
                return func(*args, **kwargs)

            flow = _detect_flow_from_project(
                original_pdf,
                entity_id=entity_id,
                package_entity_id=package_entity_id,
                app_entity_id=app_entity_id,
            )
            set_app_flow(flow)
            if flow == AppFlow.SNOWFLAKE_APP:
                _warn_snowflake_app_legacy_layout(cli_context.project_root)

            if flow == AppFlow.NATIVE_APP and single_app_and_package:
                app_definition, app_package_definition = _find_app_and_package_entities(
                    original_pdf, package_entity_id, app_entity_id, app_required
                )
                entities_to_keep = {app_package_definition.entity_id}
                kwargs["package_entity_id"] = app_package_definition.entity_id
                if app_definition:
                    entities_to_keep.add(app_definition.entity_id)
                    kwargs["app_entity_id"] = app_definition.entity_id
                for eid in list(original_pdf.entities):
                    entity_type = original_pdf.entities[eid].type.lower()
                    if (
                        entity_type in NATIVE_APP_ENTITY_TYPES
                        and eid not in entities_to_keep
                    ):
                        del original_pdf.entities[eid]

            kwargs["app_flow"] = flow
            return func(*args, **kwargs)

        return _options_decorator_factory(
            wrapper, additional_options=APP_FLOW_ROUTING_OPTIONS
        )

    return decorator
