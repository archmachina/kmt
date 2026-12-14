#!/usr/bin/env python3
"""CI/CD actions for building, testing and releasing kmt, as both a PyPI
package and a container image, from the source under src/.

Run as ./entrypoint <action> [argument].
"""

import os

import rsbt
from rsbt import action, bash, Util

REGISTRY_HOST = "docker.io"
REGISTRY_USER = "archmachina"
REGISTRY_IMAGE = f"{REGISTRY_HOST}/archmachina/kmt"

# BuildSession - tracks/parses the version for this build
bs = rsbt.BuildSession([f"0.1.0-rolling+{Util.git_sha()}"])

# PythonSession - builds/publishes src/kmt as a PyPI package
pys = rsbt.PythonSession()

# ContainerSession - builds/pushes the kmt image under src/
cs = rsbt.ContainerSession(REGISTRY_IMAGE, "src/Dockerfile", "src")

# TestingSession - runs the Dockerfile's "testing" stage via dfbar, with
# src/tests/entrypoint dispatching on the trailing "test" argument to run
# pytest
ts = rsbt.TestingSession([
    "dfbar -f ./src/Dockerfile -m test ./src test",
])

# LintingSession - lints the Dockerfile with hadolint, then runs its
# "testing" stage via dfbar, with src/tests/entrypoint's "lint" case running
# pylint and black there. That image has the package's runtime dependencies
# installed, which pylint needs to resolve the package's imports; this CI
# venv deliberately holds only the CI tooling, never src/requirements.txt.
# src/tests is black-checked but not pylint-checked: pylint doesn't
# understand pytest fixtures, so a fixture referencing another fixture by
# name trips redefined-outer-name/unused-argument false positives.
ls = rsbt.LintingSession([
    "docker run --rm -i hadolint/hadolint < ./src/Dockerfile",
    "dfbar -f ./src/Dockerfile -m test ./src lint",
])


def push_image():
    """Log in to the registry and push every tag set on the image."""
    cs.login(REGISTRY_HOST, REGISTRY_USER, os.environ["REGISTRY_TOKEN"])
    cs.push()


@action
def build():
    """Build the package and the container image at this build's version."""
    # Build the PyPI package. BUILD_VERSION is referenced by setup.py
    os.environ["BUILD_VERSION"] = bs.v_mmp
    pys.setup()
    pys.build()

    # Build the container image, stamped with the full version
    cs.build_args.append(f"VERSION={bs.v_full}")
    cs.build()


@action
def test():
    """Run pytest in the image's "testing" stage."""
    ts.run()


@action
def lint():
    """Run every linter for this repo."""
    ls.run()


@action
def clean():
    """Remove the build venv, dist output and the locally built image."""
    pys.clean_venv()
    pys.clean_dist()
    bash(f"docker image rm {REGISTRY_IMAGE} --force", ignore_rc=True)


@action
def release():
    """Build, test and push the image, and publish to PyPI and GitHub for version tags."""
    # Make sure we have a github version to base the release on
    ref = os.environ.get("GITHUB_REF", "")
    if ref == "":
        Util.fail("Missing github version reference")

    # A "v*" tag push is a real release: it updates the image's semver
    # component tags plus "latest", so "latest" always tracks the most recent
    # release rather than the most recent main commit. A push to main just
    # refreshes the "main" tag. Either way the image gets pushed.
    is_tag = ref.startswith("refs/tags/v")
    if is_tag:
        bs.update_version([ref])
        cs.tags = [
            "latest",
            bs.v_major,
            f"{bs.v_major}.{bs.v_minor}",
            f"{bs.v_major}.{bs.v_minor}.{bs.v_patch}",
        ]
    else:
        cs.tags = ["main"]

    build()
    test()
    push_image()

    if not is_tag:
        print("Not a version tag -- image pushed, nothing else to publish", flush=True)
        return

    # Publish the package to PyPI
    pys.publish("__token__", os.environ["PYPI_TOKEN"])

    # Create a github release for this tag. This repo is hosted on
    # github.com, so it's created unconditionally.
    Util.github_release(
        bs.v_stripped,
        name=f"Version {bs.v_full}",
        prerelease=bs.v_is_prerelease,
        github_token=os.environ["GITHUB_TOKEN"],
        repo=os.environ["GITHUB_REPOSITORY"],
    )


# run_action will run the action and also control the exit of
# the process (i.e. does not return)
rsbt.configure_logging(debug=True)
rsbt.run_action()
