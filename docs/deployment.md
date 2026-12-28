# Deployment

How to run a transfer as a scheduled job, with Docker Compose or Kubernetes. All files are in
[`examples/deployment`](https://github.com/aljasem-tech/multids/tree/main/examples/deployment). CI runs the Compose
example; the Kubernetes file is only checked for syntax.

## The job

[`jobs.yaml`](https://github.com/aljasem-tech/multids/blob/main/examples/deployment/jobs.yaml) names two databases and a
job that copies new and changed rows with [`sync_changes`](workflows.md#copy-only-what-has-changed). `multids run
jobs.yaml` runs it and ends. No Python code is needed. All options are described in [Jobs](jobs.md).

Three points make it safe to run on a schedule:

- **State:** the position is saved in a file after each batch. Keep that file on a volume that survives the container.
  If it is lost, the next run copies the whole table again, which is slow but does no harm.
- **One run at a time:** if a job is still running, the next one [stops at once](jobs.md#one-run-at-a-time).
- **Stopping:** containers are stopped with `SIGTERM`. The job cancels its work, closes the connections, and the next
  run continues after the last saved batch.

## Docker Compose

```bash
cd examples/deployment
echo 'first password' > mysql_password.txt
echo 'second password' > postgres_password.txt
docker compose up -d --wait mysql postgres
docker compose run --rm sync check jobs.yaml
docker compose run --rm sync
```

The second-last command tests the connections and tables. Run the last one from cron or a systemd timer. Do not commit the password files.

## Kubernetes

Build the image, set its name in
[`kubernetes.yaml`](https://github.com/aljasem-tech/multids/blob/main/examples/deployment/kubernetes.yaml), create the
secret, and apply the file:

```bash
kubectl create secret generic sync-orders \
  --from-file=mysql_password=mysql_password.txt --from-file=postgres_password=postgres_password.txt
kubectl apply -f kubernetes.yaml
```

`concurrencyPolicy: Forbid` prevents two runs at the same time. A run that fails is tried again, unless `jobs.yaml` itself
is wrong (exit code 2).

## Knowing that it works

Alert on every exit code except 0. For numbers, run the job with `--output json` and collect the lines; see
[Monitoring](jobs.md#monitoring). To prove that the copy is right, run `multids compare jobs.yaml` once a day at a quiet time.

## A service instead of a job

A program that runs all the time should report its health. `multids.health` builds the answers for `/healthz` and
`/ready`; see [Reliability & Observability](observability.md). Create the connectors once at the start, share them, and
close them at the end: each one keeps a pool of connections. See [Performance](performance.md#connections).

## Passwords

| Where the password is | Use |
|-----------------------|-----|
| A file that Docker, Kubernetes or Vault Agent writes | `FileSecret` |
| AWS Secrets Manager | `AWSSecret` |
| HashiCorp Vault or OpenBao | `VaultSecret` |
| An environment variable | `EnvironmentSecret`, or `${NAME}` in a configuration file |

With all of them except the environment variable, a password can change while the program runs. See
[Passwords that change](usage.md#passwords-that-change).
