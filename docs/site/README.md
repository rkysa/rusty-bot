# Build the SDK documentation

Install [mdBook 0.5.4](https://github.com/rust-lang/mdBook/releases/tag/v0.5.4). Use the release binary for your platform, or run `cargo install mdbook --version 0.5.4 --locked`. mdBook is a docs build tool, not an SDK dependency.

From the repository root:

```sh
mdbook serve docs/site --hostname 127.0.0.1 --port 3000
```

Open <http://127.0.0.1:3000/>. The preview rebuilds on Markdown edits. To make a static site instead:

```sh
mdbook build docs/site
```

The generated site is in `docs/site/book/`. Serve only that directory, not the repository. You can host it on any static host or behind an existing web server without running the SDK or a Rust web service. To mount it at `/docs/` instead of `/`, set the base path for the generated 404 page when building:

```sh
MDBOOK_OUTPUT__HTML__SITE_URL=/docs/ mdbook build docs/site
```

The preview server is for development only.

## Edit the guide

Chapters live in `src/` and the sidebar lives in `src/SUMMARY.md`. Update the [feature index](src/features.md) alongside any new or renamed capability. Keep examples free of credentials, private service details, and real user data. Do not commit generated HTML.
