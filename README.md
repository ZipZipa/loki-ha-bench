# loki-ha-bench

Reproducible tests of Grafana Loki in HA monolithic mode. Everything runs in Docker with synthetic logs, on one machine or on a few small VMs, so the results show behaviour, not sizing.

- [`delete-requests`](delete-requests): what happens to delete requests when several `-target=all` replicas run in the default compactor mode, and when the leader changes. Related to [grafana/loki#14985](https://github.com/grafana/loki/issues/14985) and [grafana/loki#6779](https://github.com/grafana/loki/issues/6779).
- [`deployment-modes`](deployment-modes): monolithic with 1, 3 and 6 replicas and Distributed under the same load. Related to [grafana/loki#27308](https://github.com/grafana/loki/issues/27308).
- [`multi-host`](multi-host): 3 replicas and Distributed on three VMs with S3 storage, and how an even synthetic load created latency spikes that looked like an effect of queries. Corrects a part of `deployment-modes`.

## License

[MIT](LICENSE)
