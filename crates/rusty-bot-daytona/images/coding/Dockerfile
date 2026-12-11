# Python base pinned by digest; Debian packages resolve from Trixie repositories
# at build time. Record the snapshot ID for an immutable deployed environment.
FROM python:3.12-slim-trixie@sha256:5e2bdb1b0d542d5039cffb8181c65930093949194a65c365dfb1b0fe13a4fa5b

RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        bash ca-certificates fd-find git ripgrep \
    && ln -s /usr/bin/fdfind /usr/local/bin/fd \
    && rm -rf /var/lib/apt/lists/* \
    && python3 --version \
    && rg --version \
    && fd --version \
    && mkdir /tmp/fd-check \
    && touch /tmp/fd-check/probe.txt \
    && fd --no-require-git --glob --threads 1 --print0 -- '*.txt' /tmp/fd-check | grep -q probe.txt \
    && rm -rf /tmp/fd-check \
    && git --version \
    && bash --version

RUN useradd --create-home --shell /bin/bash daytona
USER daytona
WORKDIR /home/daytona
CMD ["sleep", "infinity"]
