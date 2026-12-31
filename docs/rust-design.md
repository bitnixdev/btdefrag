# Design Principle: Elegant Objects in Rust

Apply [Elegant Objects](https://www.elegantobjects.org/) (EO) strictly to the domain core (files, locations, torrents, pieces, swarms). Stay idiomatic and data-oriented at the edges (CLI parsing, serde wire/config types, FFI, hot loops).

| EO rule | Rust application |
|---|---|
| No `null` | `Option<T>` / `Result<T, E>`. No sentinels (`-1`, `""`, `0` for missing). |
| Immutable objects | Take `&self` and return new values (`fn with_x(self, x) -> Self`). Avoid `&mut self` in public domain APIs. |
| Constructors only assign | `new()` only stores inputs — no I/O, parsing, or fallible work. Do work lazily in methods. Secondary constructors (`From`, `TryFrom`, `from_*`) delegate to `new`. |
| No getters/setters | Private fields. Expose behaviour (`torrent.verify(&disk)`), not data (`torrent.pieces()`). |
| No "-er" names | Name what a type *is*, not what it does: `ParsedTorrent`, `FragmentedFile` (not `TorrentParser`, `DefragManager`, `PieceHandler`). |
| Interfaces for public types | Public domain types implement a trait; callers depend on `impl Trait` / `&dyn Trait`. |
| Decorators over inheritance | Wrap `T: Trait` and implement the same trait (`BufReader<R>`, iterator adapters, `tower` layers). |
| Small objects | Aim for ≤4 fields and one job. Prefer newtypes (`PieceIndex(u32)`, `InfoHash([u8; 20])`). |
| No utility modules | No `utils::compute_x` grab-bags; model the concept as a type (`Checksum::new(bytes).value()`). |
| Declarative and lazy | Compose an object tree, evaluate at the edge. |
| Fail fast | Propagate typed errors with `?` and wrap context (`thiserror`/`anyhow`); never silently swallow errors. |
| Fakes, not mocks | Hand-written fakes (`FakeDisk: Disk`) next to the trait. No mocking frameworks. |
| No ORM / DTO layers | Domain objects talk to storage directly (`SqlTorrent { id, pool }`) rather than passing plain records through repository/service layers. |

```rust
trait Bytes {
    fn read(&self) -> io::Result<Vec<u8>>;
}

struct FileBytes { path: PathBuf }                       // primary object
struct Cached<B> { origin: B, cell: OnceCell<Vec<u8>> }  // decorator
struct Verified<B> { origin: B, hash: Sha1 }             // decorator

let bytes = Verified::new(Cached::new(FileBytes::new(path)), hash);
bytes.read()?;
```

Rust adaptations:
- **Enums & `match`**: use enums for closed data sets (messages, events) and traits for open behaviour. Never downcast with `Any`.
- **Caching**: interior mutability (`OnceCell` / `OnceLock`) is allowed when invisible externally.
- **Decorator cost**: use generics on hot paths, `dyn` at boundaries, and `impl Trait` returns to hide nesting.
- **Edge data**: serde config/wire structs may have `pub` fields; convert them to behavioural objects at the boundary.
- **Async traits**: keep async layers thin to avoid object-safety / `Send` friction.
- **Builders**: consume `self` and return `Self` — never mutate behind `&mut`.
- **Free functions**: small, pure, private module helpers are fine; enforce EO on public APIs and domain types.

Priorities when rules conflict: **(1)** naming, **(2)** decorators over traits, **(3)** fakes over mocks.
