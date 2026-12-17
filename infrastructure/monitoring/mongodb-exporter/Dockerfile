FROM percona/mongodb_exporter:0.54.0 AS exporter

FROM busybox:1.37.0

COPY --from=exporter /mongodb_exporter /bin/mongodb_exporter

COPY --from=exporter \
    /etc/ssl/certs/ca-certificates.crt \
    /etc/ssl/certs/ca-certificates.crt

COPY entrypoint.sh /entrypoint.sh

USER 65535:65535

EXPOSE 9216

ENTRYPOINT ["/bin/sh", "/entrypoint.sh"]
