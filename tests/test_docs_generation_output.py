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

from enum import Enum
from pathlib import Path
from textwrap import dedent
from typing import Optional
from unittest import mock

import pytest
import typer
from click import Command
from pydantic.json_schema import GenerateJsonSchema, model_json_schema
from snowflake.cli._app.dev.docs.commands_docs_generator import (
    _additional_section,
    _command_page_markdown,
    _page_examples_fallback,
    _page_usage_notes_fallback,
    _split_docstring,
    collapse_whitespace,
    mdx_escape,
)
from snowflake.cli.api.commands.command_docs import (
    DOCS_ATTRIBUTE,
    PUBLIC_PREVIEW,
    PUBLIC_PREVIEW_NO_GOV,
    Admonition,
    AdmonitionType,
    Bullet,
    BulletList,
    Code,
    CommandDocs,
    Example,
    PlainText,
    Ref,
    RelatedLink,
)
from snowflake.cli.api.commands.command_docs_rendering import (
    render_blocks_mdx,
    render_paragraph_mdx,
)
from snowflake.cli.api.project.schemas.project_definition import DefinitionV11
from typer.main import get_command


@mock.patch(
    "snowflake.cli._app.dev.docs.project_definition_generate_json_schema.ProjectDefinitionGenerateJsonSchema.generate"
)
def test_definition_file_format_generated_from_json(
    mock_generate, runner, temporary_directory
):
    property1 = {
        "path": "propertyA",
        "title": "Title of property A",
        "indents": 0,
        "item_index": 0,
        "required": False,
        "name": "propertyA",
        "add_types": False,
        "types": "",
    }

    property2 = {
        "path": "propertyA.propertyB",
        "title": "Title of property B",
        "description": "Description of property B",
        "indents": 1,
        "item_index": 1,
        "required": True,
        "name": "propertyB",
        "add_types": True,
        "types": "string",
    }
    result = {
        "result": [
            {
                "properties": [property1, property2],
                "title": "SECTION_TITLE",
                "name": "section_demo",
            }
        ]
    }

    mock_generate.return_value = result

    runner.invoke(["--docs"])
    project_definition_path = (
        Path(temporary_directory)
        / "gen_docs"
        / "project_definition"
        / "definition_section_demo.mdx"
    )

    assert project_definition_path.read_text() == dedent(
        """\
## SECTION_TITLE

### Project definition structure

```

  propertyA:
    - propertyB: <string>
```

### Project definition properties

The following table describes the project definition properties.

<Table>
  <thead>
    <tr>
      <th>Property</th>
      <th>Definition</th>
    </tr>
  </thead>
  <tbody>
    <tr>
      <td>

**propertyA**

*Optional*

      </td>
      <td>

Title of property A

      </td>
    </tr>
    <tr>
      <td>

**propertyA.propertyB**

*Required*, *string*

      </td>
      <td>

Title of property B

Description of property B

      </td>
    </tr>
  </tbody>
</Table>
"""
    )


def test_files_generated_for_each_optional_project_definition_property(
    runner, temporary_directory
):
    runner.invoke(["--docs"])
    project_definition_path = (
        Path(temporary_directory) / "gen_docs" / "project_definition"
    )
    errors = []

    model_json = model_json_schema(DefinitionV11, schema_generator=GenerateJsonSchema)
    for property_name in model_json["properties"]:
        if property_name in model_json["required"]:
            continue
        if not (project_definition_path / f"definition_{property_name}.mdx").exists():
            errors.append(f"Section `{property_name}` was not properly generated")

    assert len(errors) == 0, "\n".join(errors)


def test_all_commands_have_generated_files(
    runner, temporary_directory, get_click_context
):
    runner.invoke(["--docs"])

    pages_path = Path(temporary_directory) / "gen_docs" / "pages"

    errors = []

    def _check(command: Command, command_path: list[str] | None = None):
        command_path = command_path or []
        if getattr(command, "hidden", False):
            return
        if hasattr(command, "commands"):
            for command_name, command_info in command.commands.items():
                _check(command_info, [*command_path, command_name])
        else:
            page = pages_path.joinpath(*command_path).with_suffix(".mdx")
            if not page.is_file():
                errors.append(
                    f"Command `{' '.join(command_path)}` documentation was not properly generated"
                )

    app = get_click_context().command
    assert (
        len(app.commands) >= 1
    )  # confirm that test is actually checking some commands
    _check(app)

    assert len(errors) == 0, "\n".join(errors)


def test_flags_have_default_values(runner, temporary_directory, snapshot):
    runner.invoke(["--docs"])

    # cortex complete checks:
    # "Default: False" case
    # "--diag-log-path" flag, with tempdir path as default value
    example_generated_file = (
        Path(temporary_directory) / "gen_docs" / "pages" / "cortex" / "complete.mdx"
    )
    assert example_generated_file.exists()
    assert example_generated_file.read_text() == snapshot


def test_generated_command_page_includes_do_not_edit_comment():
    app = typer.Typer(add_completion=False)

    @app.command("demo")
    def demo():
        """Demo command."""

    page = _command_page_markdown(get_command(app), ["plugin", "demo"])
    closing_frontmatter = page.index("---\n", 3)
    heading = page.index("# snow")
    comment = page.index("{/*")
    assert page.startswith("---\n")
    assert closing_frontmatter < comment < heading
    assert "d{/*" not in page
    assert page[comment : comment + 3] == "{/*"
    assert "Do not edit this file by hand" in page
    assert "snowflake-cli" in page
    assert "Pages are updated on" in page
    assert "the next Snowflake CLI release." in page
    assert (
        "https://github.com/snowflakedb/snowflake-cli/blob/main/docs/contributing/adding-commands.md#writing-command-docs"
        in page
    )
    assert "scripts/publish_command_docs.py" not in page


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        (None, ""),
        ("", ""),
        ("plain text", "plain text"),
        ("<system_temporary_directory>", "&lt;system_temporary_directory&gt;"),
        ("before <value> after", "before &lt;value&gt; after"),
        ("ALTER STAGE {name} REFRESH", r"ALTER STAGE \{name\} REFRESH"),
    ],
)
def test_mdx_escape(value, expected):
    assert mdx_escape(value) == expected


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        (None, ""),
        ("", ""),
        ("   \n  ", ""),
        ("plain text", "plain text"),
        ("first line\nsecond line", "first line second line"),
        ("\n    indented.\n    continued.\n    ", "indented. continued."),
    ],
)
def test_collapse_whitespace(value, expected):
    assert collapse_whitespace(value) == expected


def test_option_metavar_angle_brackets_are_escaped():
    app = typer.Typer(add_completion=False)

    @app.command("list")
    def list_(
        in_scope: tuple[str, str] = typer.Option(
            (None, None),
            "--in",
            help="Specifies the scope of this command.",
        ),
    ):
        """Lists objects."""

    page = _command_page_markdown(get_command(app), ["plugin", "list"])
    assert "<em>&lt;TEXT TEXT&gt;...</em>" in page
    assert "<em><TEXT TEXT>...</em>" not in page


def test_multiline_argument_help_renders_as_a_single_line():
    app = typer.Typer(add_completion=False)

    @app.command("describe")
    def describe(
        identifier: Optional[str] = typer.Argument(
            None,
            help="""
                Identifier of the object. Example: MY_DB.MY_SCHEMA.MY_OBJECT.
                Optional if `--target` is defined in the manifest.
            """,
        ),
    ):
        """Describes an object."""

    page = _command_page_markdown(get_command(app), ["plugin", "describe"])
    arguments = page[page.index("## Arguments") : page.index("## Options")]
    help_line = next(
        line
        for line in arguments.splitlines()
        if line.startswith("Identifier of the object.")
    )
    assert "  " not in help_line
    assert help_line.endswith("is defined in the manifest.")


def test_command_help_angle_brackets_are_escaped():
    app = typer.Typer(add_completion=False)

    @app.command("demo")
    def demo():
        """Runs the <object> command."""

    overview = _command_page_markdown(get_command(app), ["plugin", "demo"]).split(
        "## Syntax"
    )[0]
    assert "Runs the &lt;object&gt; command." in overview
    assert "Runs the <object> command." not in overview


def test_render_blocks_mdx_empty_versus_plain_text():
    assert render_blocks_mdx(()) == ""
    assert render_blocks_mdx((PlainText(parts=()),)) == ""
    assert (
        render_blocks_mdx(
            (
                PlainText(parts=("Use <name>.",)),
                PlainText(parts=("Second paragraph.",)),
            )
        )
        == "Use &lt;name&gt;.\n\nSecond paragraph."
    )
    assert (
        render_blocks_mdx((PlainText(parts=("Use ", "<name>", ".")),))
        == "Use &lt;name&gt;."
    )


def test_render_blocks_mdx_rejects_unknown_blocks():
    with pytest.raises(TypeError, match="Unsupported usage-note block"):
        render_blocks_mdx(("not a block",))  # type: ignore[arg-type]


def test_render_blocks_mdx_code_span_keeps_angle_brackets_unescaped():
    assert (
        render_blocks_mdx(
            (
                PlainText(
                    parts=("Pass ", Code(value='-D "<key>=<value>"'), " to set it.")
                ),
            )
        )
        == 'Pass `-D "<key>=<value>"` to set it.'
    )


def test_render_blocks_mdx_reference():
    assert (
        render_blocks_mdx(
            (PlainText(parts=("Create a ", Ref(name="dcm-object"), ".")),)
        )
        == "Create a %dcm-object%."
    )


def test_render_blocks_mdx_bullet_list():
    assert (
        render_blocks_mdx(
            (
                PlainText(parts=("Changes:",)),
                BulletList(
                    items=(
                        Bullet(parts=("Creates <new> objects.",)),
                        Bullet(parts=("Alters existing objects.",)),
                    )
                ),
            )
        )
        == "Changes:\n\n- Creates &lt;new&gt; objects.\n- Alters existing objects."
    )


def test_render_blocks_mdx_bullet_list_with_mixed_spans():
    assert (
        render_blocks_mdx(
            (
                BulletList(
                    items=(
                        Bullet(
                            parts=(
                                "Exit code ",
                                Code(value="0"),
                                " if all tests pass.",
                            )
                        ),
                    )
                ),
            )
        )
        == "- Exit code `0` if all tests pass."
    )


def test_render_blocks_mdx_bullet_list_wraps_multiline_items():
    assert (
        render_blocks_mdx(
            (
                BulletList(
                    items=(Bullet(parts=("First line,\nsecond line.",)),),
                ),
            )
        )
        == "- First line,\n  second line."
    )


def test_render_blocks_mdx_link_empty_versus_titled():
    assert (
        render_blocks_mdx(
            (PlainText(parts=(RelatedLink(href="#label-dcm-projects-deploy"),)),)
        )
        == "[](#label-dcm-projects-deploy)"
    )
    assert (
        render_blocks_mdx(
            (
                PlainText(
                    parts=(
                        "See ",
                        RelatedLink(
                            href="#label-dcm-projects-deploy", title="the <deploy> docs"
                        ),
                        ".",
                    )
                ),
            )
        )
        == "See [the &lt;deploy&gt; docs](#label-dcm-projects-deploy)."
    )


def test_render_blocks_mdx_note_with_inline_content():
    assert render_blocks_mdx(
        (
            Admonition(
                parts=(
                    "Use ",
                    Code(value="--force"),
                    " with this ",
                    Ref(name="dcm-object"),
                    ".",
                )
            ),
        )
    ) == (
        '<Admonition type="note">\n\n'
        "Use `--force` with this %dcm-object%.\n\n"
        "</Admonition>"
    )


def test_render_paragraph_mdx_empty_versus_mixed_spans():
    assert render_paragraph_mdx(PlainText(parts=())) == ""
    assert (
        render_paragraph_mdx(
            PlainText(
                parts=(
                    "Preview ",
                    Code(value="MY_TABLE"),
                    " in a ",
                    Ref(name="dcm-object"),
                    ".",
                )
            )
        )
        == "Preview `MY_TABLE` in a %dcm-object%."
    )


def test_additional_section_empty_versus_missing():
    assert _additional_section({}, "Usage notes") is None
    assert _additional_section({"additional_sections": []}, "Usage notes") is None
    assert _additional_section(_split_docstring("Help only."), "Usage notes") is None

    params = _split_docstring("Help.\n\n## Usage notes\n\nThe notes.")
    assert _additional_section(params, "Usage notes") == "The notes."
    assert _additional_section(params, "Examples") is None

    empty_section = _split_docstring("Help.\n\n## Usage notes\n\n")
    assert _additional_section(empty_section, "Usage notes") is None


def test_page_usage_notes_fallback_empty_versus_missing():
    params = _split_docstring("Help.\n\n## Usage notes\n\nFrom the <docstring>.")
    assert _page_usage_notes_fallback(CommandDocs(), params) == "From the <docstring>."
    assert _page_usage_notes_fallback(CommandDocs(), {}) is None
    assert (
        _page_usage_notes_fallback(
            CommandDocs(usage_notes=(PlainText(parts=("From CommandDocs.",)),)), params
        )
        is None
    )
    assert _page_usage_notes_fallback(CommandDocs(usage_notes=()), params) is None


def test_page_examples_fallback_empty_versus_missing():
    params = _split_docstring("Help.\n\n## Examples\n\nsnow git setup <repo>")
    assert _page_examples_fallback(CommandDocs(), params) == "snow git setup <repo>"
    assert _page_examples_fallback(CommandDocs(), {}) is None
    assert (
        _page_examples_fallback(
            CommandDocs(examples=(Example(command="snow plugin demo"),)), params
        )
        is None
    )
    assert _page_examples_fallback(CommandDocs(examples=()), params) is None


def _demo_click_command() -> Command:
    app = typer.Typer(add_completion=False)

    @app.command("demo")
    def demo(
        object_name: str = typer.Argument(help="Name of the object."),
        force: bool = typer.Option(
            False, "--force", help="Skip the confirmation prompt."
        ),
    ):
        """Executes the demo object."""

    return get_command(app)


def test_render_command_page_with_structured_docs(snapshot):
    docs = CommandDocs(
        related=(
            RelatedLink(
                href="/developer-guide/snowflake-cli/data-pipelines/dcm-projects",
            ),
            RelatedLink(
                href="/user-guide/dcm-projects/dcm-projects-overview",
                title="DCM <projects> overview",
            ),
        ),
        usage_notes=(
            PlainText(parts=("Use `--force` to skip the prompt.",)),
            PlainText(parts=("The <object_name> object must already exist.",)),
        ),
        examples=(
            Example(
                command="snow plugin demo MY_OBJECT",
                description=PlainText(
                    parts=("The following example executes the <object_name> object:",)
                ),
                output="Object <MY_OBJECT> executed.",
            ),
            Example(
                command="snow plugin demo OTHER --force",
            ),
        ),
    )

    command = _demo_click_command()
    setattr(command.callback, DOCS_ATTRIBUTE, docs)
    rendered = _command_page_markdown(command, ["plugin", "demo"])
    assert rendered.endswith("\n")
    assert "The &lt;object_name&gt; object must already exist." in rendered
    assert "Object <MY_OBJECT> executed." in rendered
    assert rendered == snapshot


def test_example_fence_indent_is_emitted_only_when_there_is_a_command():
    docs = CommandDocs(
        examples=(
            Example(
                description=PlainText(parts=("These examples assume a project file.",)),
                command="",
            ),
            Example(
                description=PlainText(parts=("Run the command:",)),
                command="snow plugin demo MY_OBJECT",
            ),
        ),
    )
    command = _demo_click_command()
    setattr(command.callback, DOCS_ATTRIBUTE, docs)
    rendered = _command_page_markdown(command, ["plugin", "demo"])

    assert "- These examples assume a project file.\n\n- Run the command:" in rendered
    assert "- These examples assume a project file.\n  \n" not in rendered
    assert "- Run the command:\n  ```snowcli\n  snow plugin demo MY_OBJECT\n  ```" in (
        rendered
    )


def test_example_command_fence_joins_list_marker_when_description_is_missing():
    docs = CommandDocs(
        examples=(
            Example(command="snow plugin demo MY_OBJECT"),
            Example(
                description=PlainText(parts=()),
                command="snow plugin demo OTHER",
            ),
        ),
    )
    command = _demo_click_command()
    setattr(command.callback, DOCS_ATTRIBUTE, docs)
    rendered = _command_page_markdown(command, ["plugin", "demo"])

    assert "- ```snowcli\n  snow plugin demo MY_OBJECT\n  ```" in rendered
    assert "- ```snowcli\n  snow plugin demo OTHER\n  ```" in rendered
    assert "- \n  ```snowcli" not in rendered


def test_render_command_page_keeps_usage_note_links_out_of_related_topics():
    docs = CommandDocs(
        related=(RelatedLink(href="/developer-guide/snowflake-cli/index"),),
        usage_notes=(
            PlainText(
                parts=(
                    "See ",
                    RelatedLink(href="#label-dcm-projects-deploy", title="Deploying"),
                    ".",
                )
            ),
        ),
    )
    command = _demo_click_command()
    setattr(command.callback, DOCS_ATTRIBUTE, docs)
    rendered = _command_page_markdown(command, ["plugin", "demo"])
    related = rendered[
        rendered.index("<RelatedTopics>") : rendered.index("</RelatedTopics>")
    ]

    assert "See [Deploying](#label-dcm-projects-deploy)." in rendered
    assert "#label-dcm-projects-deploy" not in related
    assert "[](/developer-guide/snowflake-cli/index)" in related


def test_render_blocks_mdx_admonition_title_attributes_are_passed_through():
    assert render_blocks_mdx(
        (
            Admonition(
                parts=("Available to all accounts.",),
                admonition_type=AdmonitionType.PREVIEW,
                title="Preview Feature",
                title_suffix="— Open",
                title_href="/release-notes/preview-features",
            ),
        )
    ) == (
        '<Admonition type="preview" title="Preview Feature" '
        'titleSuffix="— Open" titleHref="/release-notes/preview-features">\n\n'
        "Available to all accounts.\n\n"
        "</Admonition>"
    )


def test_render_blocks_mdx_admonition_type_is_passed_through():
    assert render_blocks_mdx(
        (Admonition(parts=("Be careful.",), admonition_type=AdmonitionType.CAUTION),)
    ) == ('<Admonition type="caution">\n\n' "Be careful.\n\n" "</Admonition>")
    assert render_blocks_mdx(
        (Admonition(parts=("Watch out.",), admonition_type=AdmonitionType.WARNING),)
    ) == ('<Admonition type="warning">\n\n' "Watch out.\n\n" "</Admonition>")


def test_render_command_page_with_public_preview_banner():
    command = _demo_click_command()
    setattr(
        command.callback,
        DOCS_ATTRIBUTE,
        CommandDocs(
            related=(RelatedLink(href="/foo", title="Foo"),),
            banners=(PUBLIC_PREVIEW,),
        ),
    )

    rendered = _command_page_markdown(command, ["plugin", "demo"])

    assert (
        "import PublicPreview from "
        "'INCLUDE/text/sidebars/basic/public-preview.mdx'" in rendered
    )
    assert "<PublicPreview />" in rendered
    related_end = rendered.index("</RelatedTopics>")
    banner_pos = rendered.index("<PublicPreview />")
    assert banner_pos > related_end


def test_render_command_page_with_public_preview_no_gov_banner():
    command = _demo_click_command()
    setattr(
        command.callback,
        DOCS_ATTRIBUTE,
        CommandDocs(
            related=(RelatedLink(href="/foo", title="Foo"),),
            banners=(PUBLIC_PREVIEW_NO_GOV,),
        ),
    )

    rendered = _command_page_markdown(command, ["plugin", "demo"])

    assert (
        "import PublicPreviewNoGov from "
        "'INCLUDE/text/sidebars/basic/public-preview-no-gov.mdx'" in rendered
    )
    assert "<PublicPreviewNoGov />" in rendered
    related_end = rendered.index("</RelatedTopics>")
    banner_pos = rendered.index("<PublicPreviewNoGov />")
    assert banner_pos > related_end


def test_render_command_page_with_admonition_banner_before_intro():
    command = _demo_click_command()
    setattr(
        command.callback,
        DOCS_ATTRIBUTE,
        CommandDocs(
            related=(RelatedLink(href="/foo", title="Foo"),),
            banners=(
                Admonition(
                    parts=("Use the deploy command instead.",),
                    admonition_type=AdmonitionType.NOTE,
                ),
            ),
        ),
    )

    rendered = _command_page_markdown(command, ["plugin", "demo"])

    related_end = rendered.index("</RelatedTopics>")
    admonition_pos = rendered.index('<Admonition type="note">')
    syntax_pos = rendered.index("## Syntax")
    intro = rendered[
        admonition_pos : rendered.index("</Admonition>", admonition_pos)
        + len("</Admonition>")
    ]
    assert admonition_pos > related_end
    assert "Executes the demo object." in rendered
    assert rendered.index("Executes the demo object.") > admonition_pos
    assert rendered.index("Executes the demo object.") < syntax_pos
    assert "Use the deploy command instead." in intro
    assert "## Usage notes" not in rendered


def test_render_command_page_without_banners():
    rendered = _command_page_markdown(_demo_click_command(), ["plugin", "demo"])

    assert "import PublicPreview from " not in rendered
    assert "<PublicPreview />" not in rendered
    assert "import PublicPreviewNoGov from " not in rendered
    assert "<PublicPreviewNoGov />" not in rendered


def test_render_blocks_mdx_include_emits_component_tag():
    from snowflake.cli.api.commands.command_docs import DBT_DEPLOY_FORCE_WARNING

    assert render_blocks_mdx((DBT_DEPLOY_FORCE_WARNING,)) == "<DbtDeployForceWarning />"


def test_render_command_page_with_usage_note_include():
    from snowflake.cli.api.commands.command_docs import DBT_DEPLOY_FORCE_WARNING

    command = _demo_click_command()
    setattr(
        command.callback,
        DOCS_ATTRIBUTE,
        CommandDocs(usage_notes=(DBT_DEPLOY_FORCE_WARNING,)),
    )

    rendered = _command_page_markdown(command, ["plugin", "demo"])

    assert (
        "import DbtDeployForceWarning from "
        "'INCLUDE/text/dbt-deploy-force-warning.mdx'" in rendered
    )
    usage_notes = rendered.split("## Usage notes", maxsplit=1)[1]
    assert "<DbtDeployForceWarning />" in usage_notes
    assert "<Admonition" not in usage_notes


def test_render_command_page_collects_banner_and_usage_note_includes():
    from snowflake.cli.api.commands.command_docs import (
        DBT_DEPLOY_FORCE_WARNING,
        PUBLIC_PREVIEW,
    )

    command = _demo_click_command()
    setattr(
        command.callback,
        DOCS_ATTRIBUTE,
        CommandDocs(
            related=(RelatedLink(href="/foo", title="Foo"),),
            banners=(PUBLIC_PREVIEW,),
            usage_notes=(DBT_DEPLOY_FORCE_WARNING,),
        ),
    )

    rendered = _command_page_markdown(command, ["plugin", "demo"])

    public_preview_import = (
        "import PublicPreview from " "'INCLUDE/text/sidebars/basic/public-preview.mdx'"
    )
    dbt_warning_import = (
        "import DbtDeployForceWarning from "
        "'INCLUDE/text/dbt-deploy-force-warning.mdx'"
    )
    assert rendered.count(public_preview_import) == 1
    assert rendered.count(dbt_warning_import) == 1

    related_end = rendered.index("</RelatedTopics>")
    banner_pos = rendered.index("<PublicPreview />")
    assert banner_pos > related_end

    usage_notes = rendered.split("## Usage notes", maxsplit=1)[1]
    assert "<DbtDeployForceWarning />" in usage_notes


def _command_without_docs_for_page_test() -> Command:
    app = typer.Typer(add_completion=False)

    @app.command("no_command_docs")
    def no_command_docs(
        name: str = typer.Argument(help="Placeholder argument."),
    ):
        """Dummy command for docs page generation tests."""

    return get_command(app)


_DOCS_PAGE_TEST_COMMAND_PATH = ["_docs_page_test", "no_command_docs"]


def test_render_command_page_omits_extras_without_command_docs():
    rendered = _command_page_markdown(
        _command_without_docs_for_page_test(),
        _DOCS_PAGE_TEST_COMMAND_PATH,
    )

    assert rendered.startswith("---\n")
    assert "title: snow _docs_page_test no_command_docs" in rendered
    assert "description: ''" in rendered
    assert (
        "import Help from 'INCLUDE/snowcli/parameter-descriptions/help.mdx'" in rendered
    )
    assert "# snow _docs_page_test no_command_docs" in rendered
    assert "<Help />" in rendered
    assert "## Syntax" in rendered
    assert "## Arguments" in rendered
    assert "## Options" in rendered
    assert "## Usage notes" not in rendered
    assert "## Examples" not in rendered
    assert "<RelatedTopics>" not in rendered
    assert rendered.endswith("\n")
    assert not rendered.endswith("\n\n")


def test_render_command_page_falls_back_to_docstring_sections():
    app = typer.Typer(add_completion=False)

    @app.command("setup")
    def setup():
        """Sets up a git repository object.

        ## Usage notes

        You will be prompted for a <url>.

        ## Examples

        snow git setup my_repo
        """

    rendered = _command_page_markdown(get_command(app), ["git", "setup"])
    assert "## Usage notes" in rendered
    assert "You will be prompted for a &lt;url&gt;." in rendered
    assert "## Examples" in rendered
    assert "snow git setup my_repo" in rendered
    assert "## Usage notes\n\nNone" not in rendered
    assert "## Examples\n\nNone" not in rendered
    assert rendered.endswith("\n")
    assert not rendered.endswith("\n\n")


def test_empty_command_docs_usage_notes_do_not_fall_back_to_docstring():
    app = typer.Typer(add_completion=False)

    @app.command("setup")
    def setup():
        """Sets up a git repository object.

        ## Usage notes

        From the docstring.
        """

    command = get_command(app)
    setattr(command.callback, DOCS_ATTRIBUTE, CommandDocs(usage_notes=()))
    rendered = _command_page_markdown(command, ["git", "setup"])
    assert "## Usage notes" not in rendered
    assert "From the docstring." not in rendered

    setattr(command.callback, DOCS_ATTRIBUTE, CommandDocs())
    rendered = _command_page_markdown(command, ["git", "setup"])
    assert "From the docstring." in rendered


def test_empty_command_docs_examples_do_not_fall_back_to_docstring():
    app = typer.Typer(add_completion=False)

    @app.command("setup")
    def setup():
        """Sets up a git repository object.

        ## Examples

        snow git setup my_repo
        """

    command = get_command(app)
    setattr(command.callback, DOCS_ATTRIBUTE, CommandDocs(examples=()))
    rendered = _command_page_markdown(command, ["git", "setup"])
    assert "## Examples" not in rendered
    assert "snow git setup my_repo" not in rendered

    setattr(command.callback, DOCS_ATTRIBUTE, CommandDocs())
    rendered = _command_page_markdown(command, ["git", "setup"])
    assert "snow git setup my_repo" in rendered


def test_command_docs_usage_notes_win_over_docstring():
    app = typer.Typer(add_completion=False)

    @app.command("setup")
    def setup():
        """Sets up a git repository object.

        ## Usage notes

        From the docstring.
        """

    command = get_command(app)
    setattr(
        command.callback,
        DOCS_ATTRIBUTE,
        CommandDocs(usage_notes=(PlainText(parts=("From CommandDocs.",)),)),
    )
    rendered = _command_page_markdown(command, ["git", "setup"])
    assert "From CommandDocs." in rendered
    assert "From the docstring." not in rendered


def test_docs_keep_git_setup_docstring_usage_notes(runner, temporary_directory):
    result = runner.invoke(["--docs"])
    assert result.exit_code == 0, result.output

    page_path = Path(temporary_directory) / "gen_docs" / "pages" / "git" / "setup.mdx"
    content = page_path.read_text()
    assert "## Usage notes" in content
    assert (
        "The `snow git setup` command prompts for the following information:" in content
    )
    assert "## Usage notes\n\nNone" not in content


def test_docs_generated_for_each_command(
    runner, temporary_directory, get_click_context
):
    result = runner.invoke(["--docs"])
    assert result.exit_code == 0, result.output

    pages_path = Path(temporary_directory) / "gen_docs" / "pages"
    errors = []

    def _check(command: Command, directory_path: Path, command_path=None):
        if command_path is None:
            command_path = []
        if getattr(command, "hidden", False):
            return
        if hasattr(command, "commands"):
            for command_name, command_info in command.commands.items():
                new_directory_path = (
                    directory_path / command.name
                    if command.name != "default"
                    else directory_path
                )
                _check(command_info, new_directory_path, [*command_path, command_name])
        else:
            if not (directory_path / f"{command.name}.mdx").exists():
                errors.append(
                    f"Command `{' '.join(command_path)}` page was not properly generated"
                )

    app = get_click_context().command
    assert len(app.commands) >= 1
    _check(get_click_context().command, pages_path)

    assert len(errors) == 0, "\n".join(errors)


@pytest.mark.parametrize("page", ["copy", "deploy"])
def test_dbt_pages_have_no_live_version_banner(runner, temporary_directory, page):
    runner.invoke(["--docs"])

    generated = (
        Path(temporary_directory) / "gen_docs" / "pages" / "dbt" / f"{page}.mdx"
    ).read_text()
    assert "DbtLiveVersionRequired" not in generated
    assert "dbt-live-version-required" not in generated


def test_dcm_env_file_option_help_matches_docs_text():
    from snowflake.cli._plugins.dcm.commands import env_file_option

    help_text = env_file_option().help

    assert mdx_escape(help_text) == (
        "Path to a `KEY=VALUE` file that supplies values for the environment "
        "variables and secrets declared in the project manifest. For a name "
        "that's also set in the shell environment, the shell value takes "
        "precedence. For more information, see [Supply values]"
        "(/user-guide/dcm-projects/dcm-projects-supported-entities"
        "#label-dcm-projects-env-vars-supply-values)."
    )


@pytest.mark.parametrize("page", ["deploy", "plan"])
def test_dcm_pages_with_env_file_link_to_supply_values_section(
    runner, temporary_directory, page
):
    runner.invoke(["--docs"])

    generated = (
        Path(temporary_directory) / "gen_docs" / "pages" / "dcm" / f"{page}.mdx"
    ).read_text()
    assert (
        "(/user-guide/dcm-projects/dcm-projects-supported-entities"
        "#label-dcm-projects-env-vars-supply-values)" in generated
    )


def test_connection_add_page_matches_docs_content(runner, temporary_directory):
    runner.invoke(["--docs"])

    generated = (
        Path(temporary_directory) / "gen_docs" / "pages" / "connection" / "add.mdx"
    ).read_text()
    for expected in (
        "[account identifier](/user-guide/admin-account-identifier), for example "
        "`myorganization-myaccount`.",
        "the connector builds it from the account identifier, for example "
        "`myorganization-myaccount.snowflakecomputing.com`.",
        "[Python Connector API]"
        "(/developer-guide/python-connector/python-connector-api#connect).",
        "snow connection add --connection-name my_conn \\\n"
        "    --account myorganization-myaccount \\\n",
        "[connections.my_conn]",
    ):
        assert expected in generated


@pytest.mark.parametrize("flag", ["--git-commit", "--git-branch", "--git-url"])
def test_dbt_deploy_page_describes_git_metadata_stage_condition(
    runner, temporary_directory, flag
):
    runner.invoke(["--docs"])

    generated = (
        Path(temporary_directory) / "gen_docs" / "pages" / "dbt" / "deploy.mdx"
    ).read_text()
    option_start = generated.index(f"{flag} ", generated.index("## Options"))
    description = generated[option_start:].split("</dd>", 1)[0]
    assert (
        "when deploying from a stage that isn't a Git repository stage "
        "(for example, the SnowCLI temporary stage)." in description
    )
    assert "plain stage" not in description


@pytest.mark.parametrize(
    ("page", "expected_target", "stale_target"),
    [
        (
            Path("object") / "create.mdx",
            "(/sql-reference/sql-all)",
            "/sql-reference/sql-commands-all",
        ),
        (
            Path("upgrade.mdx"),
            "(/developer-guide/snowflake-cli/installation)",
            "/developer-guide/snowflake-cli/installation/installation",
        ),
    ],
)
def test_generated_pages_link_to_existing_docs_pages(
    runner, temporary_directory, page, expected_target, stale_target
):
    runner.invoke(["--docs"])

    generated = (Path(temporary_directory) / "gen_docs" / "pages" / page).read_text()
    assert expected_target in generated
    assert stale_target not in generated


class _Color(str, Enum):
    RED = "red"
    BLUE = "blue"


def _option_description(page: str, flag: str) -> str:
    start = page.index(flag, page.index("## Options"))
    end = page.index("</dd>", start)
    return page[start:end]


def test_enum_default_is_rendered_by_value():
    app = typer.Typer(add_completion=False)

    @app.command("demo")
    def demo(color: _Color = typer.Option(_Color.RED, "--color", help="Pick one.")):
        """Demo command."""

    page = _command_page_markdown(get_command(app), ["plugin", "demo"])
    description = _option_description(page, "--color")
    assert "Default: red." in description
    assert "_Color" not in description


def test_callable_default_is_not_rendered():
    app = typer.Typer(add_completion=False)

    def _dynamic_default() -> str:
        return "computed"

    @app.command("demo")
    def demo(
        source: Optional[str] = typer.Option(
            _dynamic_default, "--source", help="Where to read from."
        )
    ):
        """Demo command."""

    page = _command_page_markdown(get_command(app), ["plugin", "demo"])
    description = _option_description(page, "--source")
    assert "Where to read from." in description
    assert "Default:" not in description
    assert "function" not in description


def test_plain_defaults_are_still_rendered():
    app = typer.Typer(add_completion=False)

    @app.command("demo")
    def demo(
        verbose: bool = typer.Option(False, "--verbose", help="Be chatty."),
        count: int = typer.Option(3, "--count", help="How many."),
    ):
        """Demo command."""

    page = _command_page_markdown(get_command(app), ["plugin", "demo"])
    assert "Default: False." in _option_description(page, "--verbose")
    assert "Default: 3." in _option_description(page, "--count")


def test_feedback_page_matches_docs_style(runner, temporary_directory):
    runner.invoke(["--docs"])

    generated = (
        Path(temporary_directory) / "gen_docs" / "pages" / "feedback.mdx"
    ).read_text()
    assert "- [](/developer-guide/snowflake-cli/index)" in generated
    assert (
        "- [Snowflake CLI command reference]"
        "(/developer-guide/snowflake-cli/command-reference/overview)"
    ) in generated
    assert "pass `--yes` to acknowledge the storage warning." in generated
    assert "Pass `--last-error` to attach the id and type" in generated
    assert "—" not in generated


def test_check_snowsql_env_vars_page_documents_name_handling(
    runner, temporary_directory
):
    runner.invoke(["--docs"])

    generated = (
        Path(temporary_directory)
        / "gen_docs"
        / "pages"
        / "helpers"
        / "check-snowsql-env-vars.mdx"
    ).read_text()
    assert "This command only prints suggested %sf-cli% mappings." in generated
    assert "- `EXIT_ON_ERROR` isn't printed" in generated
    assert "- `SNOWSQL_REGION` is suggested as `SNOWFLAKE_ACCOUNT`" in generated
    assert (
        "[Manually migrate your environment variables]"
        "(/user-guide/snowsql-migrate#label-snowsql-migration-env-var-mappings)"
    ) in generated
