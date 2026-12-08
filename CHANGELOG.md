# Changelog

## 0.1.0 (unreleased)

- Clojure vars as connector and task factories for
  [delegating-connector](https://github.com/dspiteself/delegating-connector), through `VarFactoryResolver`.
- `tributary.config`: one malli schema gives a connector's `ConfigDef`, its validation and a typed parser.
- Conversion toolkit, called explicitly: `codec` (EDN, JSON, Transit, text, all UTF-8), `data` (Connect data and
  Clojure data), `headers`, and `EdnConverter`, `TransitConverter` and `ClojureJsonConverter`.
- `tributary.realm`: realm sources, routing from admin-controlled settings, and per-realm resource pools.
- `tributary.vthread`: sink and source adapters that run records and work units on virtual threads under
  structured scopes, with offsets, retries, emits and bounded shutdown.
