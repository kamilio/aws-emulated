FROM alpine/socat@sha256:beb4a68d9e4fe6b0f21ea774a0fde6c31f580dde6368939ed70100c5385b015e
RUN apk add --no-cache dnsmasq=2.91-r1
ENTRYPOINT ["dnsmasq", "--keep-in-foreground", "--no-hosts", "--no-resolv", "--cache-size=0", "--no-negcache", "--user=root", "--server=127.0.0.11"]
