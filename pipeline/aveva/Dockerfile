#syntax=docker/dockerfile:1.7
FROM ghcr.io/prefix-dev/pixi:0.87.0-jammy@sha256:ebb961ceb5c70aac0978ec3bcc45e54d9f183957287e3ee6616247958b2cf4ac

ENV PYTHON_USER ioos
ENV HOME /home/${PYTHON_USER}
ENV APP /app
ENV PIPELINE ${APP}/pipeline/aveva
ENV BR_LIB ${APP}/src/buoy_retriever
ENV SOURCE ./pipeline/aveva

# Output logging faster
ENV PYTHONUNBUFFERED 1
# Show deprecation warnings https://docs.djangoproject.com/en/2.2/howto/upgrade-version/#resolving-deprecation-warnings
ENV PYTHONWARNINGS once

ENV PIXI_FROZEN true

# Copy the minimum files needed for pixi to install buoy_retriever's dependencies
COPY pyproject.toml README.md LICENSE ${APP}/
COPY src/buoy_retriever/__init__.py ${BR_LIB}/

WORKDIR ${PIPELINE}
COPY ${SOURCE}/pyproject.toml ${SOURCE}/pixi.lock ${PIPELINE}/

RUN --mount=type=cache,id=br_aveva,target=/home/ioos/.cache/rattler/cache,uid=1000,gid=1000
RUN pixi install -e default

# Copy the rest of buoy_retriever library as an editable package
COPY ./src/buoy_retriever/ ${BR_LIB}/

RUN pixi shell-hook -e default > /shell-hook.sh \
    && echo 'exec "$@"' >> /shell-hook.sh

COPY ${SOURCE}/*.py \
    ${SOURCE}/*.jinja\
    ${SOURCE}/*.yaml \
	${SOURCE}/config \
    ${PIPELINE}/

COPY ${SOURCE}/tests/ ${PIPELINE}/tests/


COPY ${SOURCE}/config ${PIPELINE}/config
# COPY ${SOURCE}/platforms \
#     ${HOME}/platforms

ARG IMAGE_TAG
ENV IMAGE_TAG=${IMAGE_TAG:-unknown}

ENTRYPOINT ["/bin/bash", "/shell-hook.sh"]


CMD [ "dagster", "code-server", "start", "-p", "4000", "-f", "pipeline.py", "-h", "0.0.0.0" ]
