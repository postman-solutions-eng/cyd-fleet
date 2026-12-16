# Postman collections for Egbert and Carebert

Egbert (the pets) and Carebert talk to each other only over Kafka. These files test that conversation and show
off Postman's Kafka support: producer and consumer requests, SASL over TLS, scripts, and AsyncAPI specs.

| Path | What |
|---|---|
| `collections/Egbert and Carebert over Kafka` | The CLI-runnable collection: 12 requests, 35 assertions, about 3 minutes |
| `collections/Egbert and Carebert over Kafka - Schema Linked` | The same requests with every producer message and consumer topic linked to a spec, for the Postman app |
| `specs/` | Four AsyncAPI 3 specs, one per topic (`Egbert needs`, `Carebert care`, `Egbert care results`, `Egbert status`) |
| `environments/Egbert and Carebert (public demo).environment.yaml` | The demo broker, the read-only `reader` login and topic prefix |
| `environments/Egbert and Carebert (write).environment.yaml` | The `writer` user, which may produce (folders 2 and 3); its password is the Postman Vault key `kafka-demo-writer-password` |
| `environments/Egbert and Carebert (admin).environment.yaml` | The `admin` user, which may also create topics; its password is the Postman Vault key `kafka-demo-admin-password` |

## Run it

You need the Postman CLI 1.93 or later. The `public demo` environment has the address of the demo broker and the
read-only `reader` login; this copy leaves the password empty, so pass it with `--env-var "kafka_password=..."` or use the
environment in the public Postman workspace, where it is filled in (folders 1 and 4 only; the other folders write):

```
postman collection run "postman/collections/Egbert and Carebert over Kafka" \
  -e "postman/environments/Egbert and Carebert (public demo).environment.yaml" \
  --env-var "kafka_password=$READER_PASSWORD" \
  -i "1 - Egbert publishes" -i "4 - The fleet" --no-report-events
```

To run everything, use your own broker with the four topics: override `kafka_bootstrap`, `kafka_user` and
`kafka_password` with `--env-var`, or use the `write` environment (see Credentials below).

Run the whole collection, in order: folder 1 stores the pet id the other folders use. It takes about three minutes
because each consumer waits a few seconds for the topic to go quiet.

1. **Egbert publishes** reads the four topics and checks every record against the contract.
2. **Postman as the caretaker** sends a valid care action, the same action again, an unknown action and an action for
   another pet, and checks Egbert's answers (applied once, in his own voice, and rejected with a reason).
3. **Postman as Egbert** announces a hungry ghost pet, checks that Carebert sends `feed`, and that Egbert refuses it
   because the ghost is not his pet.
4. **The fleet** reads the board of all the pets and checks that each one lives on its own partition (read only).

## Credentials

Pick the environment that matches what you want to do. `public demo` reads only; its password is empty in this copy. `write` and `admin` take their passwords
from your Postman Vault: create the key named in the table (for example `kafka-demo-writer-password`) in the app's vault
and select the environment; no password is stored in these files. With the CLI, hand the vault value over with
`--env-var "vault:<key>=<value>"`:

```
postman collection run "postman/collections/Egbert and Carebert over Kafka" \
  -e "postman/environments/Egbert and Carebert (write).environment.yaml" \
  --env-var "kafka_bootstrap=$KAFKA_BOOTSTRAP" \
  --env-var "vault:kafka-demo-writer-password=$WRITER_PASSWORD" --no-report-events
```

## Things to know

- Folders 2 and 3 produce messages. A read-only user cannot run them; use a broker you control. Folder 3 adds a ghost
  pet to Carebert's statistics.
- Use `Egbert and Carebert over Kafka` with the CLI and in CI. `Egbert and Carebert over Kafka - Schema Linked` has every
  message and topic linked to a spec and is meant for the Postman app.
- For the `public demo` environment, pass the password with `--env-var "kafka_password=..."`, or type it into the CURRENT
  value of the environment in the app, where it stays local. The environment in the public workspace has it filled in.
- The requests set `strictSSL: false` because the demo broker uses a self-signed certificate.
