FROM golang:1.27-alpine AS build
WORKDIR /src
COPY go.mod ./
COPY cmd/gatewing ./cmd/gatewing
COPY internal ./internal
RUN CGO_ENABLED=0 go build -trimpath -o /out/gatewing ./cmd/gatewing

FROM scratch
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY --from=build /out/gatewing /gatewing
USER 65532:65532
EXPOSE 8080
ENTRYPOINT ["/gatewing"]
CMD ["serve", "-config", "/etc/gatewing/config.json"]
