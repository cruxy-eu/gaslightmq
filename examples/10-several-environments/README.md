# Several environments

A fake cluster and a proxy in front of a real cluster, side by side in one process.
One UI shows both.

Level: complex.

## Files

| File | Holds |
|---|---|
| `gaslight.yaml` | The environments that start together. |
| `environments/checkout-test.yaml` | A fake cluster with a proxy, on ports 29092 and up. |
| `environments/staging.yaml` | A proxy in front of a real cluster, on ports 9092 and up. |
| `worlds/orders-world.yaml`, `templates/order.json` | The data of the fake cluster. |
| `rules/orders.yaml`, `scenarios/flaky-orders.yaml` | One rule and one scenario, shared by both. |

## Run

`environments/staging.yaml` names the bootstrap server of a real cluster, `kafka-1.staging.internal:9092`.
Change it to a cluster of yours first.

```sh
gmq start
kcat -b localhost:29092 -L
kcat -b localhost:9092 -L
```

## What happens

- One process listens on both sets of ports.
  A client on `localhost:29092` talks to the fake cluster,
  and a client on `localhost:9092` talks to the real one.
  The first `kcat` lists the three nodes of the world and its `orders` topic,
  and the second one lists the brokers and the topics of your cluster.
- The UI at `http://localhost:7092` has an environment switcher.
  Switching changes what you look at. Nothing restarts.
- The rule and the scenario exist once, and both environments can use them.
- Each environment has its own state.
  Activate `flaky-orders` in `checkout-test`, and `staging` still answers truthfully.
- The World view only appears for `checkout-test`, because only `checkout-test` has a fake cluster.
