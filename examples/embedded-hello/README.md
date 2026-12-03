# embedded-hello

Runs an Ostro node inside your own process with the `ostro-embedded` crate.

```
bash scripts/build-embedded-example.sh      # builds a guest + this example, runs it twice
```

Or by hand: build a workflow module for `wasm32-wasip2`, then
`cargo run --manifest-path examples/embedded-hello/Cargo.toml -- ./data module.wasm <workflow>`.
The program prints `{"completed": <result>, "runs": <total runs in the dir>}`. Run it again on the same `./data`: the node
reopens the directory and the earlier run is still there.
