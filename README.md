# loki-ha-bench

Reproducible tests of Grafana Loki in HA monolithic mode. Everything runs in Docker on one machine with synthetic logs, so the results show behaviour, not sizing.

- [`delete-requests`](delete-requests): what happens to delete requests when several `-target=all` replicas run in the default compactor mode, and when the leader changes. Related to [grafana/loki#14985](https://github.com/grafana/loki/issues/14985) and [grafana/loki#6779](https://github.com/grafana/loki/issues/6779).
