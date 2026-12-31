#syntax=docker/dockerfile:1.7
FROM ghcr.io/prefix-dev/pixi:0.87.0-jammy@sha256:ebb961ceb5c70aac0978ec3bcc45e54d9f183957287e3ee6616247958b2cf4ac

ENV PYTHON_USER=ioos
ENV HOME=/home/${PYTHON_USER}
ENV DAGSTER_HOME=${HOME}

RUN mkdir ${HOME}

WORKDIR ${HOME}

COPY ./pixi.toml ./pixi.lock ${HOME}/
RUN --mount=type=cache,id=br_dagster,target=${HOME}.cache/rattler/cache \
    pixi install -e default

RUN pixi shell-hook -e default > /shell-hook.sh \
    && echo 'exec "$@"' >> /shell-hook.sh

ENTRYPOINT ["/bin/bash", "/shell-hook.sh"]

COPY ./dagster.yaml ./workspace.yaml ${HOME}/

EXPOSE 3002

CMD ["dagster-webserver", "-h", "0.0.0.0", "-p", "3002", "-w", "workspace.yaml"]
