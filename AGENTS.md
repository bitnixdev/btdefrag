# AGENTS.md — btdefrag

## Design Principle: Elegant Objects in Rust

btdefrag follows the [Elegant Objects](https://www.elegantobjects.org/) (EO) style, adapted to Rust. Rust already gives us much of EO: immutability by default, no null, no inheritance, private fields by default, and errors as values. The rules below cover the rest: naming, the shape of types, and how they compose.

**Scope:** apply EO strictly to the domain core (files, locations, torrents, pieces, swarms). Stay idiomatic and data-oriented at the edges (CLI parsing, serde wire/config types, FFI, hot loops).

### Rules

| EO rule | How we apply it in Rust |
|---|---|
| No `null` | `Option<T>` / `Result<T, E>`. Never use sentinel values (`-1`, `""`, `0` meaning "missing"). |
| Immutable objects | Methods take `&self` and return new values (`fn with_x(self, x) -> Self`). Avoid `&mut self` in public domain APIs where possible. |
| Constructors only assign fields | `new()` stores its inputs and does nothing else: no I/O, no parsing, no validation that can fail. Do the work lazily in methods. Secondary constructors (`From`, `TryFrom`, `from_*`) must delegate to the primary `new`. |
| No getters/setters | Keep fields private. Expose behaviour (`torrent.verify(&disk)`), not data (`torrent.pieces()`). |
| No "-er" names | Name a type after what it *is*, not what it does: `ParsedTorrent`, `FragmentedFile`, not `TorrentParser`, `DefragManager`, `PieceHandler`. |
| Every public object implements an interface | Public domain types implement a trait. Callers depend on `impl Trait` / `&dyn Trait`, not on concrete types. |
| Decorators over inheritance | Add behaviour with wrapper structs that hold an inner `T: Trait` and implement the same trait (the same pattern as `BufReader<R>`, iterator adapters, `tower` layers). |
| Small objects | Aim for ≤4 fields and one job per type. Prefer newtypes (`PieceIndex(u32)`, `InfoHash([u8; 20])`) over bare primitives. |
| No utility modules | No `utils::compute_x(a, b)` grab-bags in the domain. Model the concept as a type: `Checksum::new(bytes).value()`. |
| Declarative and lazy | Build a tree of objects, then evaluate once at the edge (the way Rust iterators work). |
| Fail fast | Propagate with `?` and typed errors. Add context by wrapping errors (`thiserror`/`anyhow`), not by catching and silently recovering. |
| Fakes, not mocks | Tests use hand-written fakes (`FakeDisk: Disk`) living next to the trait. No mocking frameworks. |
| No ORM / DTO layers | Domain objects that talk to storage directly (`SqlTorrent { id, pool }` with behaviour) rather than plain data passed through repository/service layers. |

### Shape example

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

### Where Rust pushes back (and what we do)

- **Enums and `match`:** EO bans `instanceof`, but enum matching is idiomatic Rust. Use enums for **closed** sets of data (protocol messages, events) and traits for **open** behaviour. Never downcast with `Any`.
- **Caching vs. immutability:** lazy caching needs interior mutability (`OnceCell` / `OnceLock`). Allowed as long as it can't be seen from outside.
- **Cost of decorators:** generics make deeply nested types and slow compiles; `Box<dyn Trait>` adds allocation and object-safety limits. Use generics on hot paths, `dyn` at boundaries, and `impl Trait` return types to hide nesting.
- **Plain data at the edges:** serde config and wire types may be structs with `pub` fields. Keep them at the boundary and convert them into behavioural objects right away. Don't pass them through the domain.
- **Async traits:** decorators over async traits get messy (object safety, `Send` bounds). Keep async layers thin.
- **Builders:** only builders that consume `self` and return `Self`. No builders that mutate in place behind `&mut`.
- **Free functions:** a small, pure, private helper inside a module is fine. Enforce EO on public APIs and domain types.

### Priorities

When rules conflict or time is short, these matter most: **(1)** the naming rule, **(2)** decorators over traits, **(3)** fakes over mocks.
