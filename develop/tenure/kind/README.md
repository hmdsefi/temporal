# The fork on kind

A kind cluster runs the fork's `temporal-server` on tenure membership, kind `kubernetes`, with
PostgreSQL, two history pods and one frontend, matching and worker pod each. Every pod gets
`POD_NAME`, `POD_NAMESPACE` and `POD_IP` from the downward API. `rbac.yaml` is tenure's
`k8s/rbac.yaml` unchanged: the Role `tenure` (Leases in namespace `default`), its ServiceAccount
and RoleBinding; the servers run as that ServiceAccount and need nothing else.

```shell
GOOS=linux CGO_ENABLED=0 go build -tags disable_grpc_modules -o develop/tenure/kind/bin/temporal-server ./cmd/server
GOOS=linux CGO_ENABLED=0 go build -tags disable_grpc_modules -o develop/tenure/kind/bin/temporal-sql-tool ./cmd/tools/sql
mkdir -p develop/tenure/kind/schema && cp -R schema/postgresql develop/tenure/kind/schema/
docker build -t temporal-tenure:dev develop/tenure/kind
kind create cluster
kind load docker-image temporal-tenure:dev postgres:13.5
kubectl apply -f develop/tenure/kind/rbac.yaml -f develop/tenure/kind/postgresql.yaml
kubectl wait --for=condition=complete job/temporal-schema --timeout=300s
kubectl apply -f develop/tenure/kind/config.yaml -f develop/tenure/kind/temporal.yaml
kubectl port-forward svc/temporal-frontend 7233:7233 &
./tdbg --address 127.0.0.1:7233 membership list-gossip --role history
```

Then register the namespace `default` and run `helloworld` from `temporalio/samples-go` at
`45a1de7ee9958903df08ae621472607bdd9845fc`. Delete one history pod: its replacement's member
appears in the history ring, and `helloworld` still runs.
