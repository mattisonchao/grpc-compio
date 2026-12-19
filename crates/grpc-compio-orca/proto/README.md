# Vendored protos

The ORCA protos come from [cncf/xds](https://github.com/cncf/xds) at commit
`2ac532fd44436293585084f8d94c6bdb17835af0`, licensed under Apache-2.0:

- `xds/service/orca/v3/orca.proto` is copied unchanged.
- `xds/data/orca/v3/orca_load_report.proto` is copied with its
  protoc-gen-validate annotations (`[(validate.rules)...]`) and the
  `validate/validate.proto` import removed. They don't change the wire
  format; the ranges they state are enforced by the recorders instead.
