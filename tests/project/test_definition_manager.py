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

import os
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase, mock

import pytest
from click import ClickException
from snowflake.cli.api.project.definition_manager import DefinitionManager
from snowflake.cli.api.utils.models import ProjectEnvironment

from tests.test_data.test_data import definition_v2_duplicated_entity_names
from tests_common import simulated_ansi_locale


def mock_is_file_for(*known_files):
    def fake_is_file(self):
        return str(self) in [str(Path(f)) for f in known_files]

    return mock.patch.object(Path, "is_file", autospec=True, side_effect=fake_is_file)


def _abspath_mapping(*pairs: tuple[str, str]):
    """Mock ``os.path.abspath`` for specific inputs only.

    A blanket ``return_value=...`` breaks coverage under pytest-xdist because
    unrelated ``abspath`` calls inherit fake paths like ``/hello/world/test``.
    """
    real_abspath = os.path.abspath

    def fake_abspath(path: str) -> str:
        mapped = dict(pairs)
        if path in mapped:
            return mapped[path]
        return real_abspath(path)

    return mock.patch("os.path.abspath", side_effect=fake_abspath)


class DefinitionManagerTest(TestCase):
    exception_message = "Cannot find project definition (snowflake.yml). Please provide a path to the project or run this command in a valid project directory."

    @mock.patch("os.getcwd", return_value="/hello/world")
    def test_no_project_parameter_provided(self, mock_getcwd):
        with mock_is_file_for("/hello/world/snowflake.yml") as mock_is_file:
            definition_manager = DefinitionManager()
            assert definition_manager.project_config_paths == [
                Path("/hello/world/snowflake.yml")
            ]

    @mock.patch("os.getcwd", return_value="/hello/world")
    def test_finds_local_project_definition(self, mock_getcwd):
        with mock_is_file_for(
            "/hello/world/snowflake.yml", "/hello/world/snowflake.local.yml"
        ) as mock_is_file:
            definition_manager = DefinitionManager()
            assert definition_manager.project_config_paths == [
                Path("/hello/world/snowflake.yml"),
                Path("/hello/world/snowflake.local.yml"),
            ]

    def test_double_dash_project_parameter_provided(self):
        project = "/hello/world/test"
        with _abspath_mapping((project, project)):
            with mock_is_file_for("/hello/world/snowflake.yml") as mock_is_file:
                definition_manager = DefinitionManager(project)
                assert not definition_manager.has_definition_file
                assert definition_manager.project_root == Path(project)
                assert definition_manager.project_definition is None
                assert definition_manager.template_context == {
                    "ctx": {"env": ProjectEnvironment(override_env={}, default_env={})}
                }

    def test_dash_p_parameter_provided_no_snowflake_yml_found(self):
        project = "/hello/world/test/again"
        with _abspath_mapping((project, project)):
            with mock_is_file_for("/hello/world/snowflake.yml") as mock_is_file:
                definition_manager = DefinitionManager(project)
                assert not definition_manager.has_definition_file
                assert definition_manager.project_root == Path(project)
                assert definition_manager.project_definition is None
                assert definition_manager.template_context == {
                    "ctx": {"env": ProjectEnvironment(override_env={}, default_env={})}
                }

    @mock.patch("os.getcwd", return_value="/hello/world")
    def test_dash_p_with_relative_parameter_provided_but_no_matching_project_definition(
        self, mock_getcwd
    ):
        with _abspath_mapping(("./relative", "/hello/world/relative")):
            with mock_is_file_for("/hello/world/snowflake.yml") as mock_is_file:
                definition_manager = DefinitionManager("./relative")
                assert not definition_manager.has_definition_file
                assert definition_manager.project_root == Path("/hello/world/relative")
                assert definition_manager.project_definition is None
                assert definition_manager.template_context == {
                    "ctx": {"env": ProjectEnvironment(override_env={}, default_env={})}
                }

    @mock.patch("os.path.abspath", return_value="/tmp")
    def test_find_definition_files_under_root_folder(self, mock_abs):
        with mock_is_file_for("/hello/world/snowflake.yml") as mock_is_file:
            definition_manager = DefinitionManager("/tmp")
            assert not definition_manager.has_definition_file
            assert definition_manager.project_root == Path("/tmp")
            assert definition_manager.project_definition is None
            assert definition_manager.template_context == {
                "ctx": {"env": ProjectEnvironment(override_env={}, default_env={})}
            }

    @mock.patch("os.path.abspath", return_value="/usr/user1/project")
    @mock.patch("pathlib.Path.home", return_value=Path("/usr/user1"))
    def test_find_definition_under_home_folder(self, mock_abs, path_home):
        with mock_is_file_for("/hello/world/snowflake.yml") as mock_is_file:
            definition_manager = DefinitionManager("/usr/user1/project")
            assert not definition_manager.has_definition_file
            assert definition_manager.project_root == Path("/usr/user1/project")
            assert definition_manager.project_definition is None
            assert definition_manager.template_context == {
                "ctx": {"env": ProjectEnvironment(override_env={}, default_env={})}
            }

    @mock.patch("os.getcwd", return_value="/hello/world")
    def test_base_project_definition_absent_but_user_project_definition_present(
        self, mock_getcwd
    ):
        # If only snowflake.local.yml is present, the project root is not found
        with mock_is_file_for("/hello/world/snowflake.local.yml") as mock_is_file:
            definition_manager = DefinitionManager()
            assert not definition_manager.has_definition_file
            assert definition_manager.project_root == Path("/hello/world")
            assert definition_manager.project_definition is None
            assert definition_manager.template_context == {
                "ctx": {"env": ProjectEnvironment(override_env={}, default_env={})}
            }

    def test_find_project_root(self):
        with mock_is_file_for("/hello/world/snowflake.yml") as mock_is_file:
            project_root = DefinitionManager.find_project_root(
                Path("/hello/world/relative/search/dir")
            )
            assert project_root == Path("/hello/world")

    @mock.patch("os.path.abspath", return_value="/usr/user1/project")
    @mock.patch("pathlib.Path.home", return_value=Path("/usr/user1"))
    def test_find_project_root_stops_at_home(self, mock_abs, path_home):
        with mock_is_file_for("/usr/snowflake.yml") as mock_is_file:
            assert (
                DefinitionManager.find_project_root(Path("/usr/user1/project")) is None
            )

    @mock.patch("os.path.abspath", return_value="/tmp")
    def test_find_project_root_stops_at_fs_root(self, mock_abs):
        with mock_is_file_for("/hello/work/snowflake.yml") as mock_is_file:
            assert DefinitionManager.find_project_root(Path("/tmp")) is None


def test_failed_load_is_reraised_without_calling_load_project_again():
    manager = DefinitionManager()
    with mock.patch(
        "snowflake.cli.api.project.definition_manager.load_project",
        side_effect=ClickException("boom"),
    ) as mocked_load:
        with pytest.raises(ClickException, match="boom"):
            _ = manager.project_definition
        assert mocked_load.call_count == 1
        with pytest.raises(ClickException, match="boom"):
            _ = manager.template_context
        assert mocked_load.call_count == 1


def test_rendered_and_raw_loads_are_cached_on_separate_keys():
    manager = DefinitionManager()
    rendered = mock.Mock(name="rendered")
    raw = mock.Mock(name="raw")

    def fake_load(paths, context_overrides=None, render_templates=True, encoding=None):
        return rendered if render_templates else raw

    with mock.patch(
        "snowflake.cli.api.project.definition_manager.load_project",
        side_effect=fake_load,
    ) as mocked_load:
        assert manager._project_properties is rendered  # noqa: SLF001
        assert manager._raw_project_data is raw  # noqa: SLF001
        assert mocked_load.call_count == 2
        assert manager._project_properties is rendered  # noqa: SLF001
        assert manager._raw_project_data is raw  # noqa: SLF001
        assert mocked_load.call_count == 2


def test_failed_rendered_load_does_not_skip_raw_load():
    manager = DefinitionManager()
    with mock.patch(
        "snowflake.cli.api.project.definition_manager.load_project",
        side_effect=ClickException("rendered boom"),
    ) as mocked_load:
        with pytest.raises(ClickException, match="rendered boom"):
            _ = manager.project_definition
        assert mocked_load.call_count == 1
        with pytest.raises(ClickException, match="rendered boom"):
            _ = manager.unrendered_project_definition
        assert mocked_load.call_count == 2


def test_loading_yaml_with_duplicated_keys_raises_an_error():
    with pytest.raises(ClickException) as err:
        with TemporaryDirectory() as tmpdir:
            definition_file = Path(tmpdir) / "snowflake.yml"
            definition_file.write_text(definition_v2_duplicated_entity_names)
            _ = DefinitionManager(tmpdir).project_definition

    assert (
        "While loading the project definition file, duplicate key was found: hello_world"
        in err.value.message
    )


# U+0401 encodes to UTF-8 bytes 0xD0 0x81; 0x81 is undefined in cp1252.
_DEFINITION_WITH_NON_ASCII = (
    "definition_version: '2'\n"
    "entities:\n"
    "  my_app:\n"
    "    type: streamlit\n"
    "    identifier: my_app\n"
    "    title: 'Demo \u0401 app'\n"
    "    main_file: app.py\n"
    "    artifacts:\n"
    "      - app.py\n"
)


def test_definition_manager_default_encoding_is_not_forced_utf8():
    """Without an explicit encoding, snowflake.yml is read using the platform /
    cli.encoding.file_io default. Under a simulated Windows ANSI locale, a
    non-ASCII (UTF-8 on disk) definition therefore fails to decode -- proving
    the global UTF-8 assumption has been removed."""
    with TemporaryDirectory() as tmpdir:
        (Path(tmpdir) / "snowflake.yml").write_text(
            _DEFINITION_WITH_NON_ASCII, encoding="utf-8"
        )
        with simulated_ansi_locale():
            with pytest.raises(UnicodeDecodeError):
                _ = DefinitionManager(tmpdir).project_definition


def test_definition_manager_explicit_utf8_encoding_reads_non_ascii():
    """When ``encoding='utf-8'`` is passed (as the ``snow app`` group does), a
    non-ASCII definition loads successfully even under a simulated Windows ANSI
    locale."""
    with TemporaryDirectory() as tmpdir:
        (Path(tmpdir) / "snowflake.yml").write_text(
            _DEFINITION_WITH_NON_ASCII, encoding="utf-8"
        )
        with simulated_ansi_locale():
            definition = DefinitionManager(tmpdir, encoding="utf-8").project_definition
        assert definition.entities["my_app"].title == "Demo \u0401 app"
