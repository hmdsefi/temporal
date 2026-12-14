# Three temporal-server processes on tenure gossip

The configurations `node0.yaml` to `node2.yaml` run every service in each of three processes, on
tenure gossip membership, with ports offset by 0, 100 and 200 and 16 history shards. Every process
joins through process 0's gossip addresses. `TENURE_PLACEMENT` picks `rendezvous` (the default)
or `ringcompat`.

```shell
docker compose -f ./develop/docker-compose/docker-compose.yml -f ./develop/docker-compose/docker-compose.darwin.yml up -d postgresql
make temporal-server tdbg install-schema-postgresql
for n in 0 1 2; do
  TENURE_PLACEMENT=rendezvous ./temporal-server --config-file develop/tenure/gossip/node$n.yaml --allow-no-auth start > node$n.log 2>&1 &
  sleep 3
done
# Register the namespace "default", then:
./tdbg --address 127.0.0.1:7233 membership list-gossip --role history
```

The samples are `helloworld` and `child-workflow` from `temporalio/samples-go` at
`45a1de7ee9958903df08ae621472607bdd9845fc`: start each worker, then each starter. After a
SIGKILL of the third process, the history ring has two members and both samples still run.
