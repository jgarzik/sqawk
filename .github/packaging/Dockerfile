FROM ubuntu:24.04
LABEL org.opencontainers.image.source="https://github.com/jgarzik/sqawk"
COPY sqawk /usr/local/bin/sqawk
WORKDIR /data
ENTRYPOINT ["sqawk"]
CMD ["--help"]
