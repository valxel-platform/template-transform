# syntax=docker/dockerfile:1
# uv builds a locked virtualenv; the runtime image has Python and the venv only, as a non-root user.
# Both stages use the same Python image: the venv is built for that exact Python, so the build and
# runtime images must move together (Dependabot bumps both FROM lines in one pull request, and CI
# runs the image to prove it works).
FROM python:3.15-slim-bookworm@sha256:703fe652e2a2e47adbeaad9e7513221004a80f013c7c2e01a5ddccf2854c43cc AS build
COPY --from=ghcr.io/astral-sh/uv:0.11.32@sha256:df4cae8f3a96d175e2e5f992e597550000edbe78fdc2594d5cd8de1a217f504c /uv /usr/local/bin/uv
ENV UV_COMPILE_BYTECODE=1 UV_LINK_MODE=copy UV_PYTHON_DOWNLOADS=never UV_PYTHON=/usr/local/bin/python3
WORKDIR /app
COPY pyproject.toml uv.lock ./
# git: uv fetches the platform library (valxel-py) at the commit uv.lock pins. Build stage only.
RUN apt-get update && apt-get install -y --no-install-recommends git && rm -rf /var/lib/apt/lists/*
RUN uv sync --locked --no-dev --no-install-project
COPY src src
COPY README.md ./
RUN uv sync --locked --no-dev --no-editable

FROM python:3.15-slim-bookworm@sha256:703fe652e2a2e47adbeaad9e7513221004a80f013c7c2e01a5ddccf2854c43cc
# Debian's security fixes reach slim images days after they're published; take them at build time
# so the image scan stays green between Dependabot's base-image bumps.
RUN apt-get update && apt-get upgrade -y --no-install-recommends && rm -rf /var/lib/apt/lists/*
RUN useradd --uid 10001 --no-create-home app
WORKDIR /app
COPY --from=build /app/.venv /app/.venv
COPY job.yaml transform.yaml ./
COPY dbt dbt
COPY contracts contracts
ENV PATH=/app/.venv/bin:$PATH PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
USER 10001
# One run, then exit: the platform's CronJob starts the container on job.yaml's schedule. dbt writes
# only under /tmp (the run's target directory), so the root file system stays read-only.
CMD ["job-run"]
