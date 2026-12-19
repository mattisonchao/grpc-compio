# grpc-compio-rls

The route lookup service (RLS) for
[grpc-compio](https://github.com/mattisonchao/grpc-compio) clients: each call
goes to the target a lookup service names for its keys (from the method,
headers and host). Answers are cached, lookups are throttled adaptively, and
a default target serves calls while a lookup fails.

It is the `rls_experimental` load-balancing policy: set it in a service
config, or let an xDS route's cluster specifier plugin configure it (with
`grpc-compio-xds`).
