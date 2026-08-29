"""A positive control on the suite itself: does it test the code in this tree?

Once checktrace is installed anywhere on the machine that develops it — and on
2026-08-29 it became installed, because a neighbouring package now depends on
the released version — a bare `pytest` resolves `import checktrace` to
site-packages. Every other test in this suite would still pass, reporting green
on code the run never touched. This one fails instead.
"""

import pathlib

import checktrace


REPO_SRC = pathlib.Path(__file__).resolve().parent.parent / "src"


def test_the_suite_imports_this_tree_and_not_an_installed_copy():
    imported_from = pathlib.Path(checktrace.__file__).resolve()
    assert REPO_SRC in imported_from.parents, (
        f"checktrace was imported from {imported_from}, which is outside "
        f"{REPO_SRC}. The suite is exercising an installed copy, so a green run "
        f"says nothing about the working tree. Check `pythonpath` under "
        f"[tool.pytest.ini_options] in pyproject.toml."
    )


def test_the_imported_version_matches_the_one_this_tree_declares():
    declared = (REPO_SRC / "checktrace" / "__init__.py").read_text()
    lines = [l for l in declared.splitlines() if l.startswith("__version__")]

    # A guard whose own premise breaks must say so, not raise a bare parse
    # error: read as a failure, StopIteration says nothing about what to fix.
    assert lines, (
        f"no __version__ line found in {REPO_SRC}/checktrace/__init__.py, so "
        f"this check has nothing to compare against and is guarding nothing. "
        f"The version is declared there and read from there by hatchling "
        f"([tool.hatch.version] in pyproject.toml) — if it moved, move this too."
    )

    in_tree = lines[0].split("=", 1)[1].strip().strip('"').strip("'")
    assert in_tree, (
        f"the __version__ line in {REPO_SRC}/checktrace/__init__.py parses to "
        f"an empty string, so any imported version would match it and this "
        f"check would pass while guarding nothing"
    )
    assert checktrace.__version__ == in_tree, (
        f"imported version {checktrace.__version__} does not match the "
        f"{in_tree} this tree declares — the suite is reading a different build"
    )
