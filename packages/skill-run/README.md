# skill-run

Run an SDK-staged Agent Skills bundle in a QuickJS/Wasm sandbox. The package ships Linux x64 and arm64 binaries with the matching guest embedded. It has no install scripts, npm runtime dependencies, or runtime downloads. After installation the command does not require Node.

Install a tested tarball while building an application-owned image, snapshot, or root filesystem:

```sh
npm install --global --ignore-scripts ./rusty-bot-skill-run-0.1.0.tgz
skill-run --protocol-version # rusty-bot-skill-run/2
```

The application configures the resulting absolute path to `skill-run` in the SDK. In an attached shell workspace that supports streaming writes, call the `skills` tool with `action: "stage_bundle"`, `skill`, a workspace-relative archive `destination`, and optional `assets` paths. This stages the bundle's JavaScript modules and any explicitly requested assets. Use the `sha256` returned by the tool to verify the archive before execution:

```sh
skill-run run --bundle scratch/report-review.rbsk --digest "$SHA256" \
  --entry scripts/run.mjs --input source=scratch/filtered.csv \
  --output report=scratch/report.json
```

File arguments are explicit grants. Output files must not already exist; create their parent directories before running the command. The CLI prints one JSON result with the small return value and file references. It does not stream file bytes to stdout. A skill module cannot use the shell, host filesystem, network, environment, or npm dependencies. It may use static and dynamic relative JS imports and stream staged resources from its own verified archive. See the [SDK skill guide](https://github.com/bejorock/rusty-bot/blob/main/docs/skills.md) for the scripting contract.

Build and inspect a tarball from the source checkout before publishing. This README does not assume that a registry version is already available.
