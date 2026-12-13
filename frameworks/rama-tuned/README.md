# rama-tuned

This entry uses the [Rama 0.5 application](../rama/) and its full profile list.
Run `./build.sh` to build the tuned target from the shared Dockerfile.

Each available CPU gets a current-thread Tokio runtime. Workers accept TCP
connections from the same listening sockets and share a router, PostgreSQL
pool and application cache. One worker accepts QUIC connections and
distributes them across the runtimes. ServeDir uses
`ServeDirFileIo::Worker` to read static files on the request worker.

The Compose files enable the same settings on both the proxy and application.
