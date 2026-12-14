
# test_BUILD_OPTS --build-arg use_image=testing
ARG use_image=base

################
# Base image
FROM python:3.15-slim AS base

# Work directory
RUN mkdir -p /work/bin && chmod 777 /work
WORKDIR /work
ENV HOME=/work

# Create local user account
RUN groupadd -g 1000 -r user && \
  useradd -u 1000 -g 1000 -d /work user
USER 1000:1000

# Set up python venv. pip itself is pinned in requirements.txt, where
# Renovate can bump it, and gets upgraded by the install below.
RUN python3 -m venv /work/env
ENV PATH="/work/env/bin:/work/bin:$PATH"

# Install the package's own runtime dependencies
COPY requirements.txt /work/
RUN python3 -m pip install --no-cache-dir -r /work/requirements.txt && \
    rm -f /work/requirements.txt

COPY kmt /work/kmt
ENV PYTHONPATH=/work

COPY entrypoint /work/bin/entrypoint
ENTRYPOINT [ "/work/bin/entrypoint" ]

################
# Testing image
# Used as the lint and test gate: install the test/lint requirements, then
# run pytest or pylint+black (chosen by tests/entrypoint's first argument)
# against the package installed in the base stage.
FROM base AS testing

COPY tests/requirements.txt /work/test-requirements.txt
RUN python3 -m pip install --no-cache-dir -r /work/test-requirements.txt && \
    rm -f /work/test-requirements.txt

COPY tests /work/tests
COPY pyproject.toml /work/pyproject.toml

COPY tests/entrypoint /work/bin/test-entrypoint
ENTRYPOINT [ "/work/bin/test-entrypoint" ]

################
# Final image
FROM ${use_image}

# Save build version
ARG VERSION
RUN echo "${VERSION}" > /work/build_version.txt && \
    date --iso-8601=seconds > /work/build_date.txt
