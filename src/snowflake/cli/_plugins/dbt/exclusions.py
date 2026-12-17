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

"""File exclusion for ``snow dbt deploy`` (``--exclude``, ``--exclude-gitignore``
and ``--exclude-dbtignore``).

Exclusions are applied to the temporary copy of the project that deploy
assembles before uploading, so an excluded file is never sent to the stage the
dbt project object is created from. The source directory is never modified.

``.gitignore`` and ``.dbtignore`` use the same gitignore rules. When several
sources are active, a path is excluded if any of them excludes it, so a ``!``
rule only re-includes paths excluded earlier in its own file.
"""

from __future__ import annotations

import logging
import os
import re
from collections.abc import Iterable, Mapping, Sequence, Set
from dataclasses import dataclass, field
from pathlib import Path

from snowflake.cli._plugins.dbt.constants import DBTIGNORE_FILENAME
from snowflake.cli.api.console import cli_console
from snowflake.cli.api.constants import DEFAULT_SIZE_LIMIT_MB
from snowflake.cli.api.exceptions import CliArgumentError, CliError
from snowflake.cli.api.secure_path import SecurePath

log = logging.getLogger(__name__)

GITIGNORE_FILENAME = ".gitignore"

_CONTROL_CHAR_RE = re.compile(r"[\x00-\x1f\x7f]")

# POSIX bracket classes supported by git's wildmatch, as regex class contents.
_POSIX_CLASSES = {
    "alnum": "a-zA-Z0-9",
    "alpha": "a-zA-Z",
    "blank": " \\t",
    "cntrl": "\\x00-\\x1f\\x7f",
    "digit": "0-9",
    "graph": "\\x21-\\x7e",
    "lower": "a-z",
    "print": "\\x20-\\x7e",
    "punct": "!-/:-@\\[-`{-~",
    "space": " \\t\\n\\r\\f\\v",
    "upper": "A-Z",
    "xdigit": "0-9A-Fa-f",
}


class _UnmatchablePatternError(Exception):
    """Raised while translating a pattern that git treats as never matching."""


@dataclass(frozen=True)
class _GitignoreRule:
    pattern: str
    regex: re.Pattern[str] | None
    negated: bool
    dir_only: bool
    # Rules without a slash (other than a trailing one) match the basename at
    # any depth. All others match the full path relative to the project root.
    basename_only: bool

    def matches(self, rel_path: str, is_dir: bool) -> bool:
        if self.regex is None or (self.dir_only and not is_dir):
            return False
        subject = rel_path.rsplit("/", 1)[-1] if self.basename_only else rel_path
        return self.regex.fullmatch(subject) is not None


def _translate_bracket(pattern: str, start: int) -> tuple[str, int]:
    """Translate the bracket expression opening at ``pattern[start]``.

    Returns the regex and the index just past the closing ``]``. Mirrors git's
    wildmatch: ``!`` or ``^`` negates, a leading ``]`` is literal, ``\\``
    escapes, ``[:class:]`` is supported, and a bracket never matches ``/``.
    An unterminated bracket makes the whole pattern unmatchable.
    """
    i = start + 1
    negated = False
    if i < len(pattern) and pattern[i] in "!^":
        negated = True
        i += 1
    items: list[str] = []
    first = True
    while True:
        if i >= len(pattern):
            raise _UnmatchablePatternError()
        char = pattern[i]
        if char == "]" and not first:
            i += 1
            break
        first = False
        if char == "\\":
            i += 1
            if i >= len(pattern):
                raise _UnmatchablePatternError()
            char = pattern[i]
        elif char == "[" and pattern.startswith("[:", i):
            # Like git: scan to the next "]". Only "[:name:]" is a class,
            # anything else leaves "[" as a literal member of the set.
            close = pattern.find("]", i + 2)
            if close == -1:
                raise _UnmatchablePatternError()
            if close > i + 2 and pattern[close - 1] == ":":
                name = pattern[i + 2 : close - 1]
                if name not in _POSIX_CLASSES:
                    raise _UnmatchablePatternError()
                items.append(_POSIX_CLASSES[name])
                i = close + 1
                continue
        if i + 2 < len(pattern) and pattern[i + 1] == "-" and pattern[i + 2] != "]":
            high_index = i + 2
            high = pattern[high_index]
            if high == "\\":
                high_index += 1
                if high_index >= len(pattern):
                    raise _UnmatchablePatternError()
                high = pattern[high_index]
            if char <= high:
                items.append(f"{re.escape(char)}-{re.escape(high)}")
            else:
                # Like git, a reversed range such as [z-a] matches only "z".
                items.append(re.escape(char))
            i = high_index + 1
            continue
        items.append(re.escape(char))
        i += 1
    body = "".join(items)
    if negated:
        return (f"[^/{body}]", i)
    return (f"(?!/)[{body}]", i)


def _translate_glob(pattern: str) -> str:
    """Translate a gitignore glob (leading ``/`` already stripped) to a regex."""
    out: list[str] = []
    i = 0
    length = len(pattern)
    while i < length:
        char = pattern[i]
        if char == "*":
            run_start = i
            while i < length and pattern[i] == "*":
                i += 1
            at_segment_start = run_start == 0 or pattern[run_start - 1] == "/"
            at_segment_end = (
                i == length or pattern[i] == "/" or pattern.startswith("\\/", i)
            )
            if i - run_start >= 2 and at_segment_start and at_segment_end:
                if i < length and pattern[i] == "/":
                    # "**/": zero or more leading directories.
                    out.append("(?:.*/)?")
                    i += 1
                else:
                    # Trailing "**" (or a bare "**"): anything, including "/".
                    # Before an escaped "\/", git requires at least one folder,
                    # so the "/" is left for the escape branch to match.
                    out.append(".*")
            else:
                out.append("[^/]*")
        elif char == "?":
            out.append("[^/]")
            i += 1
        elif char == "[":
            regex, i = _translate_bracket(pattern, i)
            out.append(regex)
        elif char == "\\":
            if i + 1 >= length:
                # A trailing backslash never matches in git.
                raise _UnmatchablePatternError()
            out.append(re.escape(pattern[i + 1]))
            i += 2
        else:
            out.append(re.escape(char))
            i += 1
    return "".join(out)


def _strip_trailing_spaces(line: str) -> str:
    """Drop trailing spaces unless escaped with a backslash, as git does."""
    end = len(line)
    while end > 0 and line[end - 1] == " ":
        backslashes = 0
        j = end - 2
        while j >= 0 and line[j] == "\\":
            backslashes += 1
            j -= 1
        if backslashes % 2 == 1:
            break
        end -= 1
    return line[:end]


def _parse_gitignore_line(line: str) -> _GitignoreRule | None:
    line = _strip_trailing_spaces(line)
    if not line or line.startswith("#"):
        return None
    original = line
    negated = line.startswith("!")
    if negated:
        line = line[1:]
    dir_only = line.endswith("/")
    if dir_only:
        line = line[:-1]
    if not line:
        return None
    basename_only = "/" not in line
    if line.startswith("/"):
        line = line[1:]
    try:
        regex: re.Pattern[str] | None = re.compile(_translate_glob(line), re.DOTALL)
    except _UnmatchablePatternError:
        log.debug("Ignoring ignore-file pattern that can never match: %r", original)
        regex = None
    return _GitignoreRule(
        pattern=original,
        regex=regex,
        negated=negated,
        dir_only=dir_only,
        basename_only=basename_only,
    )


def parse_gitignore(text: str) -> list[_GitignoreRule]:
    """Parse ``.gitignore`` or ``.dbtignore`` content into rules, in file order."""
    if text.startswith("\ufeff"):
        text = text[1:]
    rules = []
    for raw_line in text.split("\n"):
        if raw_line.endswith("\r"):
            raw_line = raw_line[:-1]
        rule = _parse_gitignore_line(raw_line)
        if rule is not None:
            rules.append(rule)
    return rules


class GitignoreMatcher:
    """Decides whether a single path is ignored by a list of rules.

    The last matching rule wins and a ``!`` rule re-includes. Callers walk the
    tree top-down and do not descend into an ignored directory, which gives
    git's rule that a file cannot be re-included once its parent directory is
    excluded.
    """

    def __init__(self, rules: Sequence[_GitignoreRule]):
        self._rules = list(rules)

    def is_ignored(self, rel_path: str, is_dir: bool) -> bool:
        for rule in reversed(self._rules):
            if rule.matches(rel_path, is_dir):
                return not rule.negated
        return False

    def is_ignored_with_parents(self, rel_path: str, is_dir: bool) -> bool:
        """``is_ignored`` for a path whose parents have not been checked yet."""
        parts = rel_path.split("/")
        for depth in range(1, len(parts)):
            if self.is_ignored("/".join(parts[:depth]), is_dir=True):
                return True
        return self.is_ignored(rel_path, is_dir)


def _load_ignore_file(
    project_root: SecurePath, filename: str, flag: str
) -> GitignoreMatcher | None:
    """Load the project-root ignore file ``filename``, or warn and return None.

    ``flag`` is the option that asked for it, named in the messages.
    """
    ignore_file = project_root / filename
    if not ignore_file.path.exists():
        cli_console.warning(
            f"{flag} was passed but no {filename} was found "
            f"in {project_root.path}. No files were excluded by {filename} rules."
        )
        return None
    if not ignore_file.path.is_file():
        raise CliError(
            f"{ignore_file.path} is not a file. Remove it or deploy without {flag}."
        )
    text = ignore_file.read_text(
        file_size_limit_mb=DEFAULT_SIZE_LIMIT_MB,
        encoding="utf-8",
        errors="surrogateescape",
    )
    return GitignoreMatcher(parse_gitignore(text))


def load_gitignore(project_root: SecurePath) -> GitignoreMatcher | None:
    """Load the project-root ``.gitignore``, or warn and return None if absent."""
    return _load_ignore_file(project_root, GITIGNORE_FILENAME, "--exclude-gitignore")


def load_dbtignore(project_root: SecurePath) -> GitignoreMatcher | None:
    """Load the project-root ``.dbtignore``, or warn and return None if absent."""
    return _load_ignore_file(project_root, DBTIGNORE_FILENAME, "--exclude-dbtignore")


def normalize_exclude_path(value: str, project_root: Path) -> Path:
    """Return ``--exclude`` ``value`` as a path relative to the project root.

    Relative values are resolved against the project root, not the current
    directory. Raises CliArgumentError when the value is empty, contains control
    characters, points at the project root itself, or points outside it.
    """
    if not value or not value.strip():
        raise CliArgumentError("--exclude value must not be empty.")
    if _CONTROL_CHAR_RE.search(value):
        raise CliArgumentError(
            "--exclude value must not contain control characters "
            "(newlines, tabs, etc.)."
        )
    root = os.path.abspath(project_root)
    # Lexical normalization, not resolve(): a symlink inside the project is
    # uploaded under its in-project path, so it must be excludable by that path.
    candidate = os.path.normpath(
        value if os.path.isabs(value) else os.path.join(root, value)
    )
    if os.path.isabs(value) and not _is_within(candidate, root):
        # The project root is resolved, so an absolute value spelled through a
        # symlinked parent (for example /tmp on macOS) needs the same treatment.
        candidate = os.path.join(
            os.path.realpath(os.path.dirname(candidate)), os.path.basename(candidate)
        )
    if os.path.normcase(candidate) == os.path.normcase(root):
        raise CliArgumentError(
            f"--exclude {value!r} points at the project root. Exclude specific "
            "folders or files inside the project instead."
        )
    if not _is_within(candidate, root):
        raise CliArgumentError(
            f"--exclude {value!r} is outside the project directory {root}. "
            "Pass a path inside the project, relative to the project root."
        )
    return Path(os.path.relpath(candidate, root))


def _is_within(candidate: str, root: str) -> bool:
    try:
        common = os.path.commonpath(
            [os.path.normcase(candidate), os.path.normcase(root)]
        )
    except ValueError:
        # Different drives on Windows.
        return False
    return common == os.path.normcase(root)


@dataclass
class DeployExclusions:
    """The exclusions requested for one deploy."""

    # The --source directory. Used to see what a staged entry was before
    # staging, which follows symlinks into real folders.
    source_root: Path
    explicit: list[Path] = field(default_factory=list)
    gitignore: GitignoreMatcher | None = None
    dbtignore: GitignoreMatcher | None = None

    @classmethod
    def build(
        cls,
        project_root: SecurePath,
        exclude: Iterable[str] | None,
        exclude_gitignore: bool,
        protected: Mapping[str, str],
        exclude_dbtignore: bool = False,
    ) -> "DeployExclusions":
        """Validate the requested exclusions before anything is uploaded.

        ``protected`` maps root-relative paths that this deploy needs to the
        reason, which is shown if an ``--exclude`` value names one of them.
        """
        explicit: list[Path] = []
        for value in exclude or []:
            rel = normalize_exclude_path(value, project_root.path)
            if rel == Path(GITIGNORE_FILENAME):
                raise CliArgumentError(
                    f"--exclude {value!r} names the {GITIGNORE_FILENAME} file. "
                    "Files and folders whose names start with a dot, other than "
                    f"{DBTIGNORE_FILENAME}, are never uploaded. To exclude the "
                    "files listed in .gitignore, pass --exclude-gitignore."
                )
            protected_name = _protected_name(project_root.path, rel, protected)
            if protected_name is not None:
                raise CliArgumentError(
                    f"--exclude {value!r} would remove {protected_name}, "
                    f"{protected[protected_name]}. Remove this --exclude."
                )
            if not os.path.lexists(project_root.path / rel):
                # Not an error: CI checkouts often lack generated folders such
                # as dbt_packages. The warning still surfaces a mistyped path.
                cli_console.warning(
                    f"--exclude {value!r} does not exist in the project directory "
                    f"{project_root.path}, so it excludes nothing. Paths are "
                    "relative to the project root."
                )
                continue
            if rel not in explicit:
                explicit.append(rel)
        gitignore = load_gitignore(project_root) if exclude_gitignore else None
        dbtignore = load_dbtignore(project_root) if exclude_dbtignore else None
        return cls(
            explicit=explicit,
            gitignore=gitignore,
            dbtignore=dbtignore,
            source_root=project_root.path,
        )

    @property
    def active(self) -> bool:
        return bool(self.explicit) or bool(self._ignore_files)

    @property
    def _ignore_files(self) -> list[tuple[str, GitignoreMatcher]]:
        """The loaded ignore files, as (file name, matcher) pairs."""
        loaded = [
            (GITIGNORE_FILENAME, self.gitignore),
            (DBTIGNORE_FILENAME, self.dbtignore),
        ]
        return [(name, matcher) for name, matcher in loaded if matcher is not None]

    def excludes(self, rel_path: str | Path) -> bool:
        """Whether a top-level file such as env.yml would be excluded.

        Callers skip redacting or validating a file this returns True for, so
        it must never be True for a file that apply() keeps. apply() removes
        staged paths, and a symlink or hard link to an excluded file is staged
        as its own copy, so this compares paths without resolving them.
        """
        rel = Path(rel_path)
        if any(rel.is_relative_to(path) for path in self.explicit):
            return True
        if rel == Path(DBTIGNORE_FILENAME):
            # apply() keeps .dbtignore even when an ignore-file rule matches it.
            return False
        return any(
            matcher.is_ignored_with_parents(rel.as_posix(), is_dir=False)
            for _, matcher in self._ignore_files
        )

    def apply(
        self,
        staging_dir: Path,
        protected: Set[str],
        injected: Set[str] = frozenset(),
    ) -> int:
        """Remove excluded entries from ``staging_dir`` and return the files removed.

        ``staging_dir`` is the temporary copy that is uploaded. Paths in
        ``protected`` (POSIX, relative to the root) are kept even when an
        ignore-file rule matches them. That is reported with a warning, except
        for ``injected`` paths, which the CLI wrote from another directory.
        The project-root .dbtignore is also kept, so the server-side dbt parse
        can apply it. Only an explicit ``--exclude .dbtignore`` removes it.
        """
        removed = 0
        for rel in self.explicit:
            target = staging_dir / rel
            if not os.path.lexists(target):
                # Already removed by an earlier, broader --exclude.
                continue
            removed += _remove(target)
            log.debug("Excluded %s (--exclude)", rel)
        if self._ignore_files:
            removed += self._apply_ignore_files(staging_dir, protected, injected)
        return removed

    def _matching_ignore_file(self, rel: str, is_dir: bool) -> str | None:
        """The name of the first ignore file that excludes ``rel``, if any."""
        for name, matcher in self._ignore_files:
            if matcher.is_ignored(rel, is_dir=is_dir):
                return name
        return None

    def _apply_ignore_files(
        self,
        staging_dir: Path,
        protected: Set[str],
        injected: Set[str],
    ) -> int:
        # One top-down walk for all ignore files. Not descending into a folder
        # that any file excludes gives each file git's semantics and makes the
        # result their union: a "!" rule cannot re-include what another file
        # excluded.
        removed = 0
        for dirpath, dirnames, filenames in os.walk(staging_dir):
            current = Path(dirpath)
            rel_dir = current.relative_to(staging_dir).as_posix()
            prefix = "" if rel_dir == "." else rel_dir + "/"
            kept_dirs = []
            for name in sorted(dirnames):
                rel = prefix + name
                # Git treats a symlink as a file, so "shared/" does not match a
                # symlinked folder, while "shared" does. Staging has replaced
                # the symlink with a real folder, so ask the source tree.
                is_dir = not self._is_source_symlink(rel)
                source = self._matching_ignore_file(rel, is_dir=is_dir)
                if source is not None:
                    removed += _remove(current / name)
                    log.debug("Excluded %s/ (%s)", rel, source)
                else:
                    kept_dirs.append(name)
            dirnames[:] = kept_dirs
            for name in sorted(filenames):
                rel = prefix + name
                source = self._matching_ignore_file(rel, is_dir=False)
                if source is None:
                    continue
                if rel == DBTIGNORE_FILENAME:
                    cli_console.warning(
                        f"{DBTIGNORE_FILENAME} matches a {source} rule but was "
                        "uploaded anyway, so dbt can apply it. To leave it out, "
                        f"pass --exclude {DBTIGNORE_FILENAME}."
                    )
                    continue
                if rel in protected:
                    if rel not in injected:
                        cli_console.warning(
                            f"{rel} matches a {source} rule but is "
                            "required to deploy a dbt project, so it was uploaded "
                            "anyway."
                        )
                    continue
                removed += _remove(current / name)
                log.debug("Excluded %s (%s)", rel, source)
        return removed

    def _is_source_symlink(self, rel: str) -> bool:
        return (self.source_root / rel).is_symlink()


def _protected_name(root: Path, rel: Path, protected: Mapping[str, str]) -> str | None:
    """Return the protected name ``rel`` refers to, if any.

    On a case-insensitive file system "DBT_PROJECT.YML" is dbt_project.yml, so
    a name that differs only in case counts when it is the same file.
    """
    rel_name = rel.as_posix()
    if rel_name in protected:
        return rel_name
    for name in protected:
        if name.lower() != rel_name.lower():
            continue
        try:
            if os.path.samestat(os.lstat(root / rel), os.lstat(root / name)):
                return name
        except OSError:
            continue
    return None


def _remove(target: Path) -> int:
    """Remove a staged file or directory and return how many files it held."""
    if target.is_dir() and not target.is_symlink():
        count = sum(len(files) for _, _, files in os.walk(target))
        SecurePath(target).rmdir(recursive=True)
        return count
    # Staged files are symlinks into the source (or copies). Unlink removes
    # the staged entry only, never the source file.
    SecurePath(target).unlink()
    return 1
