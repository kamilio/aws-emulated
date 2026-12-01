The descriptor sets in this directory were compiled unchanged from the official
[OpenTelemetry protobuf schemas](https://github.com/open-telemetry/opentelemetry-proto)
at tags `v0.7.0` and `v1.0.0`, under the accompanying Apache 2.0 license.
Copyright 2019, OpenTelemetry Authors.
They let the stream integration test use independent, version-specific decoders
without requiring protoc or network access during tests.

To reproduce, check out the corresponding tag and run `protoc 31.1`:

```sh
protoc -I. --include_imports --descriptor_set_out=VERSION.pb \
  opentelemetry/proto/collector/metrics/v1/metrics_service.proto
```
